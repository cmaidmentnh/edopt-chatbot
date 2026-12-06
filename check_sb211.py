from models import SessionLocal, Legislation
db = SessionLocal()
bills = db.query(Legislation).filter(Legislation.bill_number.ilike('%SB%211%')).all()
for b in bills:
    print(f"Bill: {b.bill_number}")
    print(f"Title: {b.title}")
    print(f"Status: {b.status}")
    body = b.body_text or ""
    print(f"Body (200 chars): {body[:200]}")
    print("---")
if not bills:
    print("No SB211 found in database")
db.close()
