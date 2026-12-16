import csv


def replace_crsp_table_from_csv(conn, table, file_path):
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    # COPY loads by position, so check both the names and order before replacing the data.
    expected_columns = tuple(column.name for column in table.columns if column.name != "id")
    with file_path.open(newline="", encoding="utf-8") as csv_file:
        csv_columns = tuple(column.lower() for column in next(csv.reader(csv_file), ()))

    if csv_columns != expected_columns:
        raise ValueError(
            f"Unexpected CSV columns for {table.fullname}. "
            f"Expected {expected_columns!r}, received {csv_columns!r}."
        )

    conn.replace_table_from_csv(table, expected_columns, file_path)
