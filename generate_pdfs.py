"""
Generate PDF documentation from the Contoso project markdown files.
Produces two PDFs: README.pdf and architecture.pdf in the docs/ folder.
"""

import re
from fpdf import FPDF


class ContosoPDF(FPDF):
    """Custom PDF with consistent header/footer styling."""

    def __init__(self, title_text):
        super().__init__()
        self.title_text = title_text
        self.set_auto_page_break(auto=True, margin=20)

    def header(self):
        self.set_font("Helvetica", "B", 9)
        self.set_text_color(100, 100, 100)
        self.cell(0, 8, self.title_text, align="L")
        self.cell(0, 8, "Contoso Data Platform", align="R", new_x="LMARGIN", new_y="NEXT")
        self.set_draw_color(0, 120, 212)
        self.set_line_width(0.4)
        self.line(10, self.get_y(), 200, self.get_y())
        self.ln(4)

    def footer(self):
        self.set_y(-15)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(140, 140, 140)
        self.cell(0, 10, f"Page {self.page_no()}/{{nb}}", align="C")

    def add_title(self, text):
        self.set_font("Helvetica", "B", 22)
        self.set_text_color(0, 90, 180)
        self.ln(6)
        self.multi_cell(0, 11, text)
        self.ln(2)

    def add_h2(self, text):
        self.ln(4)
        self.set_font("Helvetica", "B", 14)
        self.set_text_color(0, 70, 150)
        self.multi_cell(0, 8, text)
        self.set_draw_color(0, 120, 212)
        self.set_line_width(0.25)
        self.line(10, self.get_y() + 1, 200, self.get_y() + 1)
        self.ln(4)

    def add_h3(self, text):
        self.ln(3)
        self.set_font("Helvetica", "B", 11)
        self.set_text_color(30, 30, 30)
        self.multi_cell(0, 7, text)
        self.ln(2)

    def add_paragraph(self, text):
        self.set_font("Helvetica", "", 10)
        self.set_text_color(40, 40, 40)
        text = self._sanitize_text(self._clean_bold_italic(text))
        self.multi_cell(0, 5.5, text)
        self.ln(2)

    def add_bullet(self, text, indent=0):
        self.set_font("Helvetica", "", 10)
        self.set_text_color(40, 40, 40)
        text = self._sanitize_text(self._clean_bold_italic(text))
        x = 14 + indent
        self.set_x(x)
        bullet_char = "-"
        self.cell(5, 5.5, bullet_char)
        self.multi_cell(0, 5.5, text)
        self.ln(1)

    def add_numbered(self, number, text):
        self.set_font("Helvetica", "", 10)
        self.set_text_color(40, 40, 40)
        text = self._sanitize_text(self._clean_bold_italic(text))
        self.set_x(14)
        self.cell(8, 5.5, f"{number}.")
        self.multi_cell(0, 5.5, text)
        self.ln(1)

    def add_code_block(self, code):
        self.ln(1)
        self.set_fill_color(245, 245, 245)
        self.set_draw_color(200, 200, 200)
        self.set_font("Courier", "", 7.5)
        self.set_text_color(30, 30, 30)

        lines = code.split("\n")
        line_h = 4.2
        block_h = len(lines) * line_h + 6

        if self.get_y() + block_h > 270:
            self.add_page()

        start_y = self.get_y()
        self.rect(12, start_y, 186, block_h, style="DF")
        self.ln(3)

        for line in lines:
            self.set_x(15)
            safe = self._sanitize_text(line)
            self.cell(0, line_h, safe, new_x="LMARGIN", new_y="NEXT")
        self.ln(4)

    def add_table(self, headers, rows):
        self.ln(2)
        n_cols = len(headers)
        usable = 186
        col_w = usable / n_cols

        row_h = 6.5

        total_h = (len(rows) + 1) * row_h + 4
        if self.get_y() + total_h > 270:
            self.add_page()

        self.set_font("Helvetica", "B", 8.5)
        self.set_fill_color(0, 90, 180)
        self.set_text_color(255, 255, 255)
        self.set_x(12)
        for h in headers:
            self.cell(col_w, row_h, f" {h}", border=1, fill=True)
        self.ln()

        self.set_font("Helvetica", "", 8)
        fill = False
        for row in rows:
            if fill:
                self.set_fill_color(240, 246, 255)
            else:
                self.set_fill_color(255, 255, 255)
            self.set_text_color(40, 40, 40)
            self.set_x(12)
            for cell_val in row:
                safe = self._sanitize_text(cell_val)
                self.cell(col_w, row_h, f" {safe}", border=1, fill=True)
            self.ln()
            fill = not fill
        self.ln(3)

    @staticmethod
    def _sanitize_text(text):
        """Replace unicode box-drawing / tree chars with ASCII equivalents."""
        replacements = {
            "\u2502": "|",   # │
            "\u251c": "|",   # ├
            "\u2514": "`",   # └
            "\u2500": "-",   # ─
            "\u252c": "+",   # ┬
            "\u2510": "+",   # ┐
            "\u250c": "+",   # ┌
            "\u2518": "+",   # ┘
            "\u253c": "+",   # ┼
            "\u2524": "|",   # ┤
            "\u00a0": " ",   # non-breaking space
            "\u2013": "--",  # en dash
            "\u2014": "--",  # em dash
            "\u201c": '"',   # left double quote
            "\u201d": '"',   # right double quote
            "\u2018": "'",   # left single quote
            "\u2019": "'",   # right single quote
        }
        for uni, asc in replacements.items():
            text = text.replace(uni, asc)
        return text.encode("latin-1", "replace").decode("latin-1")

    def _clean_bold_italic(self, text):
        text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
        text = re.sub(r"\*(.+?)\*", r"\1", text)
        text = re.sub(r"`(.+?)`", r"\1", text)
        return text


def parse_table(lines):
    """Parse markdown table lines into headers and rows."""
    headers = []
    rows = []
    for i, line in enumerate(lines):
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        cells = [c for c in cells if c]
        if i == 0:
            headers = cells
        elif i == 1:
            continue
        else:
            rows.append(cells)
    return headers, rows


def render_md_to_pdf(md_text, pdf_title, output_path):
    """Convert markdown text to a styled PDF."""
    pdf = ContosoPDF(pdf_title)
    pdf.alias_nb_pages()
    pdf.add_page()

    lines = md_text.split("\n")
    i = 0

    while i < len(lines):
        line = lines[i]
        stripped = line.strip()

        if not stripped or stripped == "---":
            i += 1
            continue

        # Title (h1)
        if stripped.startswith("# ") and not stripped.startswith("## "):
            pdf.add_title(stripped[2:])
            i += 1
            continue

        # H2
        if stripped.startswith("## "):
            pdf.add_h2(stripped[3:])
            i += 1
            continue

        # H3
        if stripped.startswith("### "):
            pdf.add_h3(stripped[4:])
            i += 1
            continue

        # Code block
        if stripped.startswith("```"):
            code_lines = []
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i])
                i += 1
            i += 1
            pdf.add_code_block("\n".join(code_lines))
            continue

        # Table
        if "|" in stripped and i + 1 < len(lines) and "---" in lines[i + 1]:
            table_lines = []
            while i < len(lines) and "|" in lines[i].strip():
                table_lines.append(lines[i])
                i += 1
            headers, rows = parse_table(table_lines)
            if headers and rows:
                pdf.add_table(headers, rows)
            continue

        # Numbered list
        num_match = re.match(r"^(\d+)\.\s+(.*)", stripped)
        if num_match:
            pdf.add_numbered(num_match.group(1), num_match.group(2))
            i += 1
            continue

        # Bullet (- or *)
        if stripped.startswith("- ") or stripped.startswith("* "):
            indent = 0
            if line.startswith("  "):
                indent = 6
            pdf.add_bullet(stripped[2:], indent)
            i += 1
            continue

        # Regular paragraph
        para_lines = [stripped]
        i += 1
        while i < len(lines):
            nxt = lines[i].strip()
            if (not nxt or nxt == "---" or nxt.startswith("#") or
                    nxt.startswith("```") or nxt.startswith("- ") or
                    nxt.startswith("* ") or ("|" in nxt) or
                    re.match(r"^\d+\.\s+", nxt)):
                break
            para_lines.append(nxt)
            i += 1
        pdf.add_paragraph(" ".join(para_lines))
        continue

    pdf.output(output_path)
    print(f"Generated: {output_path}")


if __name__ == "__main__":
    import os

    base = os.path.dirname(os.path.abspath(__file__))
    docs_dir = os.path.join(base, "docs")

    documents = [
        ("README.md", None, "Contoso Ingestion Framework - README", "Contoso_README.pdf"),
        (None, "architecture.md", "Contoso Ingestion Framework - Architecture", "Contoso_Architecture.pdf"),
        (None, "step_by_step_guide.md", "Contoso Ingestion Framework - Step-by-Step Guide", "Contoso_Step_by_Step_Guide.pdf"),
    ]

    for root_file, docs_file, title, out_name in documents:
        if root_file:
            src_path = os.path.join(base, root_file)
        else:
            src_path = os.path.join(docs_dir, docs_file)
        with open(src_path, encoding="utf-8") as f:
            md_text = f.read()
        render_md_to_pdf(md_text, title, os.path.join(docs_dir, out_name))

    print("All PDFs generated successfully.")
