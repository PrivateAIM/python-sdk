"""Shared fixtures for unit tests.

Small, inline stand-ins for FHIR search-set bundles as streamed from a FHIR server
(mirroring the structure of real Observation / QuestionnaireResponse exports),
so tests do not depend on large untracked JSON files.
"""
import pytest


_BASE_URL = "http://node1.privateaim.dev/fhir"
_LOINC = "http://loinc.org"


def _age_observation(patient: str, age: float) -> dict:
    return {
        "fullUrl": f"{_BASE_URL}/Observation/age-{patient}",
        "resource": {
            "resourceType": "Observation",
            "id": f"age-{patient}",
            "status": "final",
            "code": {"coding": [{"system": _LOINC, "code": "30525-0", "display": "Age"}]},
            "subject": {"reference": f"Patient/{patient}"},
            "valueQuantity": {"value": age, "unit": "years", "system": "http://unitsofmeasure.org", "code": "a"},
        },
        "search": {"mode": "match"},
    }


def _gene_observation(patient: str, gene: str, count: int) -> dict:
    return {
        "fullUrl": f"{_BASE_URL}/Observation/gene-observation-{patient}-{gene}",
        "resource": {
            "resourceType": "Observation",
            "id": f"gene-observation-{patient}-{gene}",
            "status": "final",
            "category": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/observation-category",
                                      "code": "laboratory", "display": "Laboratory"}]}],
            "code": {"coding": [{"system": _LOINC, "code": "69548-6", "display": "Genetic variant assessment"}]},
            "subject": {"reference": f"Patient/{patient}"},
            "component": [
                {
                    "code": {"coding": [{"system": _LOINC, "code": "48018-6", "display": "Gene studied [ID]"}]},
                    "valueCodeableConcept": {"coding": [{"system": "http://ensembl.org", "code": gene}]},
                },
                {
                    "code": {"coding": [{"system": _LOINC, "code": "48003-8",
                                         "display": "DNA sequence variation identifier [Identifier]"}]},
                    "valueQuantity": {"value": count, "unit": "count",
                                      "system": "http://unitsofmeasure.org", "code": "count"},
                },
            ],
        },
        "search": {"mode": "match"},
    }


def _questionnaire_response(patient: str, answers: dict) -> dict:
    items = []
    for link_id, value in answers.items():
        value_key = "valueString" if isinstance(value, str) else "valueDecimal"
        items.append({"linkId": link_id, "answer": [{value_key: value}]})
    return {
        "fullUrl": f"{_BASE_URL}/QuestionnaireResponse/qr-{patient}",
        "resource": {
            "resourceType": "QuestionnaireResponse",
            "id": f"qr-{patient}",
            "status": "completed",
            "questionnaire": "http://privateaim.de/fhir/Questionnaire/1",
            "subject": {"reference": f"Patient/{patient}"},
            "item": items,
        },
        "search": {"mode": "match"},
    }


def _bundle(entries: list) -> dict:
    return {"resourceType": "Bundle", "type": "searchset", "total": len(entries), "entry": entries}


@pytest.fixture
def stream_observation_data():
    """Observation bundle mixing gene-count observations (with components) and plain age observations."""
    counts = {
        "C00039": {"ENSG00000000003": 1192, "ENSG00000000005": 3, "ENSG00000000419": 812},
        "C00040": {"ENSG00000000003": 954, "ENSG00000000005": 0, "ENSG00000000419": 1021},
        "C00041": {"ENSG00000000003": 1310, "ENSG00000000005": 7, "ENSG00000000419": 688},
    }
    ages = {"C00039": 18.0, "C00040": 54.0, "C00041": 67.0}
    entries = []
    for patient, genes in counts.items():
        entries.append(_age_observation(patient, ages[patient]))
        entries.extend(_gene_observation(patient, gene, count) for gene, count in genes.items())
    return _bundle(entries)


@pytest.fixture
def stream_questionnaire_data():
    """QuestionnaireResponse bundle with string and decimal answers; one item is only present for some patients."""
    return _bundle([
        _questionnaire_response("C00039", {"id": "C00039", "run": "SRR10676821", "rin": 8.4,
                                           "age": 18.0, "sex": "M", "weight": 70.0, "diabetes": "No"}),
        _questionnaire_response("C00040", {"id": "C00040", "run": "SRR10676822", "rin": 7.9,
                                           "age": 54.0, "sex": "F", "weight": 62.5, "diabetes": "Yes",
                                           "lvmass": 151.3}),
        _questionnaire_response("C00041", {"id": "C00041", "run": "SRR10676823", "rin": 9.1,
                                           "age": 67.0, "sex": "M", "weight": 88.0, "diabetes": "No"}),
    ])
