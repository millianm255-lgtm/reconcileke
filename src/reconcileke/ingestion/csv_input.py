"""Bounded binary input and a strict CSV record parser."""

import re
from dataclasses import dataclass
from typing import BinaryIO


@dataclass(frozen=True, slots=True)
class Location:
    record_number: int
    start_line: int
    end_line: int


class InputError(ValueError):
    def __init__(self, code: str, message: str, location: Location, column: int | None):
        super().__init__(message)
        self.code = code
        self.location = location
        self.column = column


class CSVInput:
    def __init__(self, stream: BinaryIO, delimiter: str, max_bytes: int,
                 max_field_chars: int, max_record_bytes: int):
        self.stream = stream
        self.delimiter = delimiter
        self.max_bytes = max_bytes
        self.max_field_chars = max_field_chars
        self.max_record_bytes = max_record_bytes
        self.unquoted = re.compile('[^"' + re.escape(delimiter) + ']*')

    def __iter__(self):
        fields = []
        fragments = []
        field_length = 0
        quoted = False
        after_quote = False
        line_number = 0
        start_line = 1
        record_number = 0
        total_bytes = record_bytes = 0

        def failure(code, message, column=None):
            return InputError(code, message, Location(
                record_number, start_line, max(start_line, line_number)
            ), column)

        def append(fragment):
            nonlocal field_length
            field_length += len(fragment)
            if field_length > self.max_field_chars:
                raise failure("field_too_long", "Field exceeds the character limit", len(fields))
            if fragment:
                fragments.append(fragment)

        def finish_field():
            nonlocal field_length
            fields.append("".join(fragments))
            fragments.clear()
            field_length = 0

        while True:
            remaining_input = self.max_bytes - total_bytes
            remaining_record = self.max_record_bytes - record_bytes
            try:
                raw = self.stream.readline(min(remaining_input, remaining_record) + 1)
            except OSError as exc:
                line_number += 1
                raise failure("input_read_error", "Could not read the input stream") from exc
            if not raw:
                if quoted:
                    raise failure("malformed_csv", "Unclosed quoted field at end of input", len(fields))
                return
            line_number += 1
            if len(raw) > remaining_input:
                raise failure("input_too_large", "Input exceeds the byte limit")
            if len(raw) > remaining_record:
                raise failure("record_too_large", "Record exceeds the byte limit")
            total_bytes += len(raw)
            record_bytes += len(raw)
            try:
                line = raw.decode("utf-8-sig" if line_number == 1 else "utf-8")
            except UnicodeDecodeError as exc:
                raise failure("invalid_encoding", "Input must be UTF-8") from exc
            ending = ""
            if line.endswith("\r\n"):
                line, ending = line[:-2], "\r\n"
            elif line.endswith("\n"):
                line, ending = line[:-1], "\n"
            if "\r" in line:
                raise failure("malformed_csv", "Bare carriage return")
            if not quoted and '"' not in line:
                values = line.split(self.delimiter) if line else []
                for column, value in enumerate(values):
                    if len(value) > self.max_field_chars:
                        raise failure("field_too_long", "Field exceeds the character limit", column)
                if values or ending:
                    yield Location(record_number, start_line, line_number), values
                    record_number += 1
                start_line = line_number + 1
                record_bytes = 0
                continue

            position = 0
            while position < len(line):
                if quoted:
                    quote = line.find('"', position)
                    if quote == -1:
                        append(line[position:])
                        break
                    append(line[position:quote])
                    position = quote + 1
                    if line[position:position + 1] == '"':
                        append('"')
                        position += 1
                        continue
                    quoted, after_quote = False, True
                elif after_quote or line[position] == self.delimiter:
                    if line[position] != self.delimiter:
                        raise failure("malformed_csv", "Expected a delimiter after a closing quote", len(fields))
                    finish_field()
                    after_quote = False
                    position += 1
                elif line[position] == '"':
                    quoted = True
                    position += 1
                else:
                    match = self.unquoted.match(line, position)
                    append(match[0])
                    position = match.end()
                    if position < len(line) and line[position] == '"':
                        raise failure("malformed_csv", "Quote inside an unquoted field", len(fields))
            if quoted:
                append(ending)
                continue
            finish_field()
            yield Location(record_number, start_line, line_number), fields
            fields = []
            after_quote = False
            record_number += 1
            start_line = line_number + 1
            record_bytes = 0
