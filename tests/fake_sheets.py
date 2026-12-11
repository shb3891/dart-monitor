"""
테스트용 가짜 구글 시트 (gspread Worksheet/Spreadsheet 흉내).
네트워크 없이 main.py / update_holdings.py 전체 흐름을 돌려보기 위한 것.
"""
import re
import gspread


def _col_to_idx(col):
    n = 0
    for ch in col:
        n = n * 26 + (ord(ch) - 64)
    return n - 1


def parse_a1(rng, max_rows=None, max_cols=None):
    """'C5:O5' → (r0, c0, r1, c1) 0부터, 끝 포함. 'A2:I' 같은 열린 범위도 지원."""
    rng = rng.split('!')[-1]
    parts = rng.split(':')

    def one(p, is_end):
        m = re.fullmatch(r'([A-Z]*)(\d*)', p)
        col, row = m.group(1), m.group(2)
        c = _col_to_idx(col) if col else (max_cols - 1 if is_end else 0)
        r = int(row) - 1 if row else ((max_rows - 1) if is_end else 0)
        return r, c

    r0, c0 = one(parts[0], False)
    r1, c1 = one(parts[1], True) if len(parts) > 1 else (r0, c0)
    return r0, c0, r1, c1


class FakeWorksheet:
    def __init__(self, title, values=None, rows=1000, cols=30):
        self.title = title
        self.row_count = max(rows, len(values or []))
        self.col_count = max(cols, max((len(r) for r in (values or [[]])), default=0))
        self.grid = [[''] * self.col_count for _ in range(self.row_count)]
        for i, row in enumerate(values or []):
            for j, v in enumerate(row):
                self.grid[i][j] = '' if v is None else str(v)
        self.writes = []      # (A1 범위, 값) 기록
        self.formats = []
        self.deleted = []
        self.hooks = {}       # 'before_write' 등 테스트용 끼어들기

    # ---- 읽기
    def get_all_values(self):
        last = 0
        width = 0
        for i, row in enumerate(self.grid):
            w = max((j + 1 for j, v in enumerate(row) if v != ''), default=0)
            if w:
                last = i + 1
                width = max(width, w)
        return [list(r[:width]) for r in self.grid[:last]]

    def acell(self, label):
        r0, c0, _, _ = parse_a1(label, self.row_count, self.col_count)
        v = self.grid[r0][c0] if r0 < self.row_count and c0 < self.col_count else ''
        return type('Cell', (), {'value': v or None})()

    def col_values(self, col):
        vals = [r[col - 1] if col - 1 < len(r) else '' for r in self.grid]
        while vals and vals[-1] == '':
            vals.pop()
        return vals

    # ---- 쓰기
    def _write(self, rng, values):
        r0, c0, r1, c1 = parse_a1(rng, self.row_count, self.col_count)
        if r0 + len(values) > self.row_count or (values and c0 + max(len(v) for v in values) > self.col_count):
            raise RuntimeError(f"격자 밖 쓰기: {rng} (rows={self.row_count}, cols={self.col_count})")
        for i, row in enumerate(values):
            for j, v in enumerate(row):
                self.grid[r0 + i][c0 + j] = '' if v is None else str(v)
        self.writes.append((rng, values))

    def update(self, values, range_name=None, **kw):
        if 'before_write' in self.hooks:
            self.hooks.pop('before_write')(self)
        self._write(range_name, values)

    def batch_update(self, data, **kw):
        if 'before_write' in self.hooks:
            self.hooks.pop('before_write')(self)
        for d in data:
            self._write(d['range'], d['values'])

    def batch_clear(self, ranges):
        for rng in ranges:
            r0, c0, r1, c1 = parse_a1(rng, self.row_count, self.col_count)
            for i in range(r0, min(r1, self.row_count - 1) + 1):
                for j in range(c0, min(c1, self.col_count - 1) + 1):
                    self.grid[i][j] = ''

    def format(self, rng, fmt):
        self.formats.append((rng, fmt))

    def batch_format(self, formats):
        self.formats.extend((f['range'], f['format']) for f in formats)

    def freeze(self, **kw):
        pass

    # ---- 행/열
    def add_rows(self, n):
        self.grid += [[''] * self.col_count for _ in range(n)]
        self.row_count += n

    def add_cols(self, n):
        for r in self.grid:
            r += [''] * n
        self.col_count += n

    def delete_rows(self, idx, end=None):
        end = end or idx
        for _ in range(end - idx + 1):
            self.deleted.append(self.grid[idx - 1][:])
            del self.grid[idx - 1]
            self.grid.append([''] * self.col_count)

    def insert_rows(self, values, row=1, **kw):
        for k, v in enumerate(values):
            new = [''] * self.col_count
            for j, x in enumerate(v):
                new[j] = '' if x is None else str(x)
            self.grid.insert(row - 1 + k, new)
            self.row_count += 1


class FakeSpreadsheet:
    def __init__(self, portfolio):
        self.sheets = [portfolio]

    def get_worksheet(self, i):
        return self.sheets[i]

    def worksheet(self, title):
        for s in self.sheets:
            if s.title == title:
                return s
        raise gspread.exceptions.WorksheetNotFound(title)

    def add_worksheet(self, title, rows=1000, cols=26):
        ws = FakeWorksheet(title, [], rows=rows, cols=cols)
        self.sheets.append(ws)
        return ws
