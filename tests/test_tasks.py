
from worker.tasks import process_text, analyze_csv, execute_job


def test_process_text():
    result = process_text("hello taskflow world")

    assert result["word_count"] == 3
    assert result["character_count"] == 20
    assert result["uppercase_text"] == "HELLO TASKFLOW WORLD"


def test_analyze_csv():
    csv_data = (
        "name,age,salary\n"
        "Alice,22,30000\n"
        "Bob,24,40000\n"
        "Charlie,23,35000"
    )

    result = analyze_csv(csv_data)

    assert result["row_count"] == 3
    assert result["column_count"] == 3
    assert result["numeric_averages"]["age"] == 23
    assert result["numeric_averages"]["salary"] == 35000


def test_execute_job():
    job = {
        "type": "text_processing",
        "payload": "testing taskflow"
    }

    result = execute_job(job)

    assert result["word_count"] == 2


def test_invalid_job_type():
    job = {
        "type": "invalid_type",
        "payload": "test"
    }

    try:
        execute_job(job)
        assert False, "Expected ValueError"
    except ValueError:
        pass
