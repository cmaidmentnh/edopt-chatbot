from models import ContentPage, Provider, remove_gone


def add(db, n=20):
    db.add_all([Provider(id=i, title=f"School {i}", url=f"https://edopt.org/{i}", slug=str(i)) for i in range(n)])
    db.commit()


def ids(db):
    return {i for (i,) in db.query(Provider.id)}


def test_removes_what_is_no_longer_published(db):
    add(db)
    assert remove_gone(db, Provider, range(2, 20)) == 2
    assert ids(db) == set(range(2, 20))


def test_keeps_everything_when_wordpress_answers_short(db):
    add(db)
    assert remove_gone(db, Provider, []) == 0
    assert remove_gone(db, Provider, range(10)) == 0
    assert len(ids(db)) == 20


def test_posts_do_not_remove_pages(db):
    db.add_all([ContentPage(id=i, title=str(i), url=str(i), slug=str(i), content_type="post") for i in range(20)])
    db.add(ContentPage(id=99, title="About", url="a", slug="a", content_type="page"))
    db.commit()
    assert remove_gone(db, ContentPage, range(1, 20), content_type="post") == 1
    assert db.get(ContentPage, 99) is not None
