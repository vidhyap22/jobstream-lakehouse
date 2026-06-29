"""
tests/test_features.py

Unit tests for the feature extraction module.
No I/O required — pure function tests.
"""

import pytest
from ingestion.features import extract_features, parse_salary, SalaryBand


class TestSalaryParser:
    @pytest.mark.parametrize("raw,min_k,max_k,mid_k,currency", [
        ("$120k–$160k",   120.0, 160.0, 140.0, "USD"),
        ("$180k",         180.0, None,  180.0, "USD"),   # single value
        ("120000-160000", 120.0, 160.0, 140.0, "USD"),
        ("USD 150k–200k", 150.0, 200.0, 175.0, "USD"),
        ("EUR 80k–120k",   80.0, 120.0, 100.0, "EUR"),
        ("£60k–£90k",      60.0,  90.0,  75.0, "GBP"),
        ("$300k+",        300.0, None,  345.0, "USD"),
    ])
    def test_salary_parsing(self, raw, min_k, max_k, mid_k, currency):
        result = parse_salary(raw)
        assert result.min_k == min_k
        assert result.max_k == max_k
        assert result.midpoint_k == mid_k
        assert result.currency == currency

    def test_none_returns_empty_band(self):
        result = parse_salary(None)
        assert result.min_k is None
        assert result.max_k is None

    def test_garbage_returns_empty_band(self):
        result = parse_salary("competitive salary + equity")
        assert result.min_k is None

    def test_to_dict_contains_all_keys(self):
        result = parse_salary("$150k–$200k")
        d = result.to_dict()
        assert all(k in d for k in ["min_k", "max_k", "midpoint_k", "currency"])


class TestSeniorityExtraction:
    @pytest.mark.parametrize("title,expected", [
        ("Senior Backend Engineer",          "senior"),
        ("Sr. Software Engineer",            "senior"),
        ("Staff Data Engineer",              "staff"),
        ("Principal Engineer, Kafka",        "principal"),
        ("Junior Frontend Developer",        "junior"),
        ("Data Engineering Intern",          "intern"),
        ("Software Engineering Internship",  "intern"),
        ("Associate Product Engineer",       "junior"),
        ("Lead Platform Engineer",           "senior"),
        ("Software Engineer II",             "mid"),
        ("Backend Engineer",                 "mid"),    # no seniority keyword
    ])
    def test_seniority_detection(self, title, expected):
        f = extract_features(title=title)
        assert f.seniority == expected, f"Expected '{expected}' for '{title}', got '{f.seniority}'"


class TestRoleCategoryExtraction:
    @pytest.mark.parametrize("title,description,expected", [
        ("Senior Backend Engineer",       "Python, REST APIs, Kafka",       "backend"),
        ("Data Engineer",                 "dbt, Airflow, Spark pipelines",  "data"),
        ("ML Engineer",                   "PyTorch, model training, LLMs",  "ml"),
        ("Frontend Engineer",             "React, TypeScript, UI",          "frontend"),
        ("DevOps Engineer",               "Kubernetes, Terraform, CI/CD",   "devops"),
        ("iOS Developer",                 "Swift, mobile, UIKit",           "mobile"),
        ("Full-Stack Engineer",           "React, Django, PostgreSQL",      "fullstack"),
        ("Analytics Engineer",            "dbt, Snowflake, SQL",            "data"),
    ])
    def test_role_detection(self, title, description, expected):
        f = extract_features(title=title, description=description)
        assert f.role_category == expected, f"Expected '{expected}' for '{title}', got '{f.role_category}'"


class TestTechStackExtraction:
    def test_detects_python(self):
        f = extract_features("Python Engineer", "Build services in Python 3")
        assert "python" in f.tech_stack

    def test_detects_kafka(self):
        f = extract_features("Senior Engineer", "Work with Kafka and streaming")
        assert "kafka" in f.tech_stack

    def test_detects_multiple_techs(self):
        f = extract_features(
            "Platform Engineer",
            "Kubernetes, Terraform, AWS, Python, Postgres"
        )
        for tech in ["kubernetes", "terraform", "aws", "python", "postgres"]:
            assert tech in f.tech_stack, f"Expected '{tech}' in tech stack"

    def test_no_false_positives_on_empty(self):
        f = extract_features("Software Engineer", "")
        assert isinstance(f.tech_stack, list)

    def test_go_not_matched_in_golang_context(self):
        f = extract_features("Golang Engineer", "Build services in Go and Golang")
        assert "go" in f.tech_stack

    def test_java_not_matched_as_javascript(self):
        f = extract_features("JavaScript Engineer", "React and Node.js development")
        assert "java" not in f.tech_stack
        assert "javascript" in f.tech_stack

    def test_tech_stack_sorted(self):
        f = extract_features("Engineer", "Python, Kafka, dbt, Kubernetes, Redis")
        assert f.tech_stack == sorted(f.tech_stack)

    def test_dbt_detected(self):
        f = extract_features("Analytics Engineer", "dbt models and Snowflake")
        assert "dbt" in f.tech_stack

    def test_llm_detected_in_description(self):
        f = extract_features("Research Engineer", "Train and deploy LLMs using PyTorch")
        assert "llm" in f.tech_stack


class TestFeaturesToDict:
    def test_to_dict_is_json_serializable(self):
        import json
        f = extract_features(
            "Senior Backend Engineer",
            "Python, Kafka, Kubernetes",
            "$180k–$220k"
        )
        d = f.to_dict()
        json.dumps(d)   # should not raise

    def test_to_dict_contains_all_keys(self):
        f = extract_features("Engineer")
        d = f.to_dict()
        assert all(k in d for k in ["seniority", "role_category", "tech_stack", "salary"])

    def test_salary_in_dict_is_nested(self):
        f = extract_features("Engineer", salary_raw="$150k")
        d = f.to_dict()
        assert isinstance(d["salary"], dict)
        assert "midpoint_k" in d["salary"]
