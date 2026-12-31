import pytest

from wp_client import infer_education_style


@pytest.mark.parametrize("names,expected", [
    (["Education Freedom Account Provider", "Religious School"], "private"),
    (["Private School", "Religious School"], "private"),
    (["Charter School"], "charter"),
    (["Public School"], "public"),
    (["Homeschool Groups", "Religious School"], "homeschool"),
    (["Special Education"], "other"),
])
def test_type(names, expected):
    assert infer_education_style(names, [n.lower().replace(" ", "-") for n in names]) == expected
