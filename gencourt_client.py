"""
GenCourt SQL Server client for NH legislation and RSA lookups.
Queries NHLegislatureDB for RSA statutes, current legislation, sponsors, committees, and hearings.
"""
import logging
import pymssql
from bs4 import BeautifulSoup

from config import GENCOURT_HOST, GENCOURT_PORT, GENCOURT_USER, GENCOURT_PASS, GENCOURT_DB

logger = logging.getLogger(__name__)

# Education-related RSA chapters to ingest
EDUCATION_CHAPTERS = [
    "77-G",      # Child Care Provider Employer Tax Credit
    "170-E",     # Child Care Licensing
    "186",       # Department of Education
    "186-C",     # Special Education
    "189",       # School Attendance
    "193",       # Pupils
    "193-A",     # Home Education
    "193-B",     # Drug-Free School Zones
    "193-C",     # Statewide Testing
    "193-D",     # Safe School Zones
    "193-E",     # Adequate Public Education
    "193-F",     # Pupil Safety and Violence Prevention
    "194",       # School Districts
    "194-B",     # Charter Schools
    "194-C",     # Area Schools
    "194-D",     # STEM Education
    "194-F",     # Education Freedom Accounts
    "198",       # Education Funding
    "200",       # State Colleges and Universities
]

# Education-related subject codes used in GenCourt.
# EDG (general) and EDF (finance, added in 2026) are the two in use now.
EDUCATION_SUBJECT_CODES = [
    "EDG", "EDF",
    "EDH", "EDA", "EDS", "EDC", "EDP", "EDT", "EDU", "EDV", "EDR",
]

# Committees whose bills are all education bills. (S02 is Capital Budget, not education.)
HOUSE_EDUCATION_COMMITTEES = [
    "H05",  # Education (before it was split)
    "H62",  # Education Policy and Administration
    "H63",  # Education Funding
]
SENATE_EDUCATION_COMMITTEES = [
    "S05",  # Education
    "S91",  # Education and Workforce Development
    "s42",  # Education Finance
]


def get_connection():
    """Get a pymssql connection to GenCourt."""
    return pymssql.connect(
        server=GENCOURT_HOST,
        port=GENCOURT_PORT,
        user=GENCOURT_USER,
        password=GENCOURT_PASS,
        database=GENCOURT_DB,
        tds_version="7.1",
    )


def clean_rsa_html(html_text: str) -> str:
    """Strip HTML from RSA text fields."""
    if not html_text:
        return ""
    soup = BeautifulSoup(html_text, "html.parser")
    return soup.get_text(separator="\n").strip()


def fetch_education_rsas() -> list:
    """Fetch education-related RSA sections from GenCourt."""
    conn = get_connection()
    cursor = conn.cursor(as_dict=True)

    placeholders = ",".join(["%s"] * len(EDUCATION_CHAPTERS))
    query = f"""
        SELECT id, TitleNo, ChapterNo, SectionNo,
               Title, Chapter, Section, rsa, EntireRSA, url
        FROM NH_RSA
        WHERE ChapterNo IN ({placeholders})
        ORDER BY ChapterNo, SectionNo
    """

    cursor.execute(query, tuple(EDUCATION_CHAPTERS))
    rows = cursor.fetchall()
    conn.close()

    results = []
    for row in rows:
        results.append({
            "id": row["id"],
            "title_no": row["TitleNo"],
            "chapter_no": row["ChapterNo"],
            "section_no": row["SectionNo"],
            "title_name": row["Title"],
            "chapter_name": row["Chapter"],
            "section_name": row["Section"],
            "rsa_text": clean_rsa_html(row["rsa"]),
            "entire_rsa": row["EntireRSA"],
        })

    logger.info(f"Fetched {len(results)} RSA sections")
    return results


# The state keeps only the current term in Legislation. When a term ends its bills move
# to PastLegislation and the raw legislationID numbers start over, so the raw id is only
# good for lookups inside one fetch. Never store it as a bill's identity.
_BILL_COLUMNS = """
    legislationID AS legislation_id, LSR AS lsr, CondensedBillNo AS bill_number,
    LSRTitle AS title, SessionYear AS session_year, GeneralStatusCode AS general_status,
    HouseStatusCode AS house_status, SenateStatusCode AS senate_status,
    SubjectCode AS subject_code, HouseCurrentCommitteeCode AS house_committee,
    SenateCurrentCommitteeCode AS senate_committee
"""


def _marks(values) -> str:
    return ",".join(["%s"] * len(values))


def _to_text(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value or ""


def _load_bill(cursor, bill: dict, past: bool) -> dict:
    """Add sponsors, docket, committee, hearing and text to a bill row."""
    bill_id, year = bill["legislation_id"], bill["session_year"]

    if past:
        cursor.execute("""
            SELECT leg.PersonID, s.PrimeSponsor, leg.FirstName, leg.LastName,
                   leg.party, leg.District, leg.LegislativeBody
            FROM PastSponsors s
            JOIN Legislators leg ON leg.Employeeno = s.employeeNo
            WHERE s.SessionYear = %s AND s.lsr = %s
              AND (s.SponsorWithdrawn IS NULL OR s.SponsorWithdrawn = 0)
            ORDER BY s.PrimeSponsor DESC, leg.LastName
        """, (year, int(bill["lsr"])))
    else:
        cursor.execute("""
            SELECT leg.PersonID, s.PrimeSponsor, leg.FirstName, leg.LastName,
                   leg.party, leg.District, leg.LegislativeBody
            FROM Sponsors s
            JOIN Legislators leg ON leg.PersonID = s.PersonID
            WHERE s.LegislationID = %s
              AND (s.SponsorWithdrawn IS NULL OR s.SponsorWithdrawn = 0)
            ORDER BY s.PrimeSponsor DESC, leg.LastName
        """, (bill_id,))
    sponsors = [
        {
            "person_id": s["PersonID"],
            "first_name": s["FirstName"],
            "last_name": s["LastName"],
            "party": s["party"],
            "district": s["District"],
            "legislative_body": s["LegislativeBody"],
            "is_prime_sponsor": bool(s["PrimeSponsor"]),
        }
        for s in cursor.fetchall()
    ]

    cursor.execute(f"""
        SELECT TOP 5 StatusDate, Description
        FROM {"PastDocket" if past else "Docket"}
        WHERE legislationid = %s
        ORDER BY statusorder DESC, StatusDate DESC
    """, (bill_id,))
    docket = [
        f"{str(d['StatusDate'] or '')[:10]}: {_to_text(d['Description'])}"
        for d in cursor.fetchall()
    ]

    committee_name = None
    committee_code = bill["house_committee"] or bill["senate_committee"]
    if committee_code:
        cursor.execute("""
            SELECT committeename FROM Committees
            WHERE CommitteeCode = %s AND ActiveCommittee = 1
        """, (committee_code,))
        row = cursor.fetchone()
        committee_name = row["committeename"] if row else None

    hearing = None
    if not past:
        # VHearings also holds last term's hearings under the old, reused ids.
        # A term's hearings start in December of the even year before it.
        term_start = year - 1 if year % 2 else year - 2
        cursor.execute("""
            SELECT TOP 1 cname, starttime, roomnbr, buildingname
            FROM VHearings
            WHERE LegislationID = %s AND starttime >= %s
            ORDER BY starttime DESC
        """, (bill_id, f"{term_start}-12-01"))
        row = cursor.fetchone()
        if row and row["starttime"]:
            hearing = {
                "committee": row["cname"],
                "date": str(row["starttime"])[:10],
                "room": f"{row['buildingname'] or ''} {row['roomnbr'] or ''}".strip(),
            }

    if past:
        cursor.execute("""
            SELECT TOP 1 text AS bill_text FROM PastLegislationText
            WHERE legislationID = %s ORDER BY id DESC
        """, (bill_id,))
    else:
        cursor.execute("""
            SELECT TOP 1 Text AS bill_text FROM LegislationText
            WHERE LegislationID = %s ORDER BY LegislationTextID DESC
        """, (bill_id,))
    row = cursor.fetchone()

    return {
        "bill_number": bill["bill_number"].replace(" ", "").upper(),
        "title": bill["title"],
        "session_year": year,
        "general_status": bill["general_status"],
        "house_status": bill["house_status"],
        "senate_status": bill["senate_status"],
        "subject_code": bill["subject_code"],
        "bill_text_summary": _to_text(row["bill_text"])[:3000] if row else "",
        "committee_name": committee_name,
        "next_hearing_date": hearing["date"] if hearing else None,
        "next_hearing_room": hearing["room"] if hearing else None,
        "hearing": hearing,
        "docket_summary": "\n".join(docket),
        "sponsors": sponsors,
    }


def fetch_education_legislation(past_year: int = None) -> list:
    """Fetch education bills: the current term, or one past session year if given."""
    conn = get_connection()
    try:
        cursor = conn.cursor(as_dict=True)
        past = past_year is not None
        params = [
            *EDUCATION_SUBJECT_CODES, *HOUSE_EDUCATION_COMMITTEES, *SENATE_EDUCATION_COMMITTEES,
        ]
        if past:
            params.append(past_year)
        cursor.execute(f"""
            SELECT {_BILL_COLUMNS}
            FROM {"PastLegislation" if past else "Legislation"}
            WHERE CondensedBillNo <> ''
            AND (
                SubjectCode IN ({_marks(EDUCATION_SUBJECT_CODES)})
                OR HouseCurrentCommitteeCode IN ({_marks(HOUSE_EDUCATION_COMMITTEES)})
                OR SenateCurrentCommitteeCode IN ({_marks(SENATE_EDUCATION_COMMITTEES)})
            )
            {"AND SessionYear = %s" if past else ""}
            ORDER BY SessionYear, CondensedBillNo
        """, tuple(params))
        results = [_load_bill(cursor, bill, past) for bill in cursor.fetchall()]
    finally:
        conn.close()

    logger.info(f"Fetched {len(results)} education bills ({past_year or 'current term'})")
    return results


def lookup_rsa_section(chapter: str, section: str) -> dict | None:
    """Direct lookup of a specific RSA section."""
    conn = get_connection()
    cursor = conn.cursor(as_dict=True)

    cursor.execute("""
        SELECT id, TitleNo, ChapterNo, SectionNo,
               Title, Chapter, Section, rsa, EntireRSA
        FROM NH_RSA
        WHERE ChapterNo = %s AND SectionNo = %s
    """, (chapter, section))

    row = cursor.fetchone()
    conn.close()

    if not row:
        return None

    return {
        "title_no": row["TitleNo"],
        "chapter_no": row["ChapterNo"],
        "section_no": row["SectionNo"],
        "title_name": row["Title"],
        "chapter_name": row["Chapter"],
        "section_name": row["Section"],
        "rsa_text": clean_rsa_html(row["rsa"]),
        "entire_rsa": row["EntireRSA"],
    }


def search_rsa_by_text(search_text: str, limit: int = 10) -> list:
    """Search RSA sections by keyword in section name or chapter name."""
    conn = get_connection()
    cursor = conn.cursor(as_dict=True)

    pattern = f"%{search_text}%"
    cursor.execute("""
        SELECT TOP %s id, TitleNo, ChapterNo, SectionNo,
               Title, Chapter, Section, rsa, EntireRSA
        FROM NH_RSA
        WHERE Section LIKE %s OR Chapter LIKE %s
        ORDER BY ChapterNo, SectionNo
    """, (limit, pattern, pattern))

    rows = cursor.fetchall()
    conn.close()

    return [
        {
            "title_no": row["TitleNo"],
            "chapter_no": row["ChapterNo"],
            "section_no": row["SectionNo"],
            "title_name": row["Title"],
            "chapter_name": row["Chapter"],
            "section_name": row["Section"],
            "rsa_text": clean_rsa_html(row["rsa"]),
            "entire_rsa": row["EntireRSA"],
        }
        for row in rows
    ]


def get_bill_details(bill_number: str, session_year: int = None) -> dict | None:
    """Look up any bill by number (e.g. 'HB1268'), newest session first."""
    number = bill_number.replace(" ", "").upper()
    conn = get_connection()
    try:
        cursor = conn.cursor(as_dict=True)
        for table, past in (("Legislation", False), ("PastLegislation", True)):
            cursor.execute(f"""
                SELECT TOP 1 {_BILL_COLUMNS}
                FROM {table}
                WHERE CondensedBillNo = %s {"AND SessionYear = %s" if session_year else ""}
                ORDER BY SessionYear DESC
            """, (number, session_year) if session_year else (number,))
            bill = cursor.fetchone()
            if bill:
                return _load_bill(cursor, bill, past)
    finally:
        conn.close()
    return None
