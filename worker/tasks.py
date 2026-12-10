import csv
import io

def process_text(payload):
    text=payload.strip()

    words=text.split()

    result={
        "original_text":text,
        "word_count":len(words),
        "character_count":len(text),
        "uppercase_text":text.upper()
    }
    return result

import json
from PIL import Image


def resize_image(payload):
    config = json.loads(payload)

    input_path = config["input_path"]
    output_path = config["output_path"]

    width = config["width"]
    height = config["height"]

    if width <= 0 or height <= 0:
        raise ValueError("Image dimensions must be positive")

    with Image.open(input_path) as image:
        original_size = image.size

        resized = image.resize((width, height))
        resized.save(output_path)

    return {
        "input_path": input_path,
        "output_path": output_path,
        "original_width": original_size[0],
        "original_height": original_size[1],
        "resized_width": width,
        "resized_height": height
    }

def analyze_csv(payload):
    print("CSV PAYLOAD:", repr(payload))
    print("CSV PAYLOAD TYPE:", type(payload))

    reader = csv.DictReader(io.StringIO(payload))
    rows = list(reader)

    if not reader.fieldnames:
        raise ValueError("CSV must contain column headers")

    summary = {
        "row_count": len(rows),
        "column_count": len(reader.fieldnames),
        "columns": reader.fieldnames,
        "missing_values": {},
        "numeric_averages": {}
    }

    for column in reader.fieldnames:
        values = [row[column] for row in rows]

        summary["missing_values"][column] = sum(
            1 for value in values if not value.strip()
        )

        numbers = []
        for value in values:
            try:
                numbers.append(float(value))
            except (ValueError, TypeError):
                continue

        if numbers:
            summary["numeric_averages"][column] = (
                sum(numbers) / len(numbers)
            )

    return summary

def execute_job(job):
    job_type=job["type"]
    payload=job["payload"]
    if job_type=="text_processing":
       return process_text(payload)
    if job_type=="analyze_csv":
        return analyze_csv(payload)
    if job_type=="resize_image":
        return resize_image(payload)
    raise ValueError(f"Unsupported job type:{job_type}")