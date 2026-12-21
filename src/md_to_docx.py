"""Convertit RAPPORT.md en .docx (titres, paragraphes, listes, tableaux, images, blocs de code).
shortcut: ne gère que le Markdown utilisé dans le rapport (pas de liens imbriqués ni de tableaux fusionnés)."""
import re, sys
from pathlib import Path
from docx import Document
from docx.shared import Cm, Pt
from docx.enum.text import WD_ALIGN_PARAGRAPH

src = Path(sys.argv[1]); dst = Path(sys.argv[2]); base = src.parent
doc = Document()
for s in doc.sections:
    s.left_margin = s.right_margin = Cm(2); s.top_margin = s.bottom_margin = Cm(1.8)
doc.styles["Normal"].font.name = "Calibri"; doc.styles["Normal"].font.size = Pt(10.5)

def runs(p, text):
    # **gras**, *italique*, `code`
    for part in re.split(r"(\*\*[^*]+\*\*|`[^`]+`|\*[^*]+\*)", text):
        if not part: continue
        if part.startswith("**"): p.add_run(part[2:-2]).bold = True
        elif part.startswith("`"):
            r = p.add_run(part[1:-1]); r.font.name = "Consolas"; r.font.size = Pt(9.5)
        elif part.startswith("*") and len(part) > 2: p.add_run(part[1:-1]).italic = True
        else: p.add_run(part)

def checkbox(mm):
    box = mm.group(1)
    return "" if not box else ("☑ " if "x" in box else "☐ ")

from docx.shared import RGBColor
from docx.oxml.ns import qn
from docx.oxml import OxmlElement

def cover():
    # Page de garde (marqueur <!--COVER-->), Times New Roman, centrée, une page
    logo = str(base / "output" / "figures" / "logo_univ.png")
    t = doc.add_table(rows=1, cols=2)
    for k, align in ((0, WD_ALIGN_PARAGRAPH.LEFT), (1, WD_ALIGN_PARAGRAPH.RIGHT)):
        p = t.cell(0, k).paragraphs[0]; p.alignment = align; p.add_run().add_picture(logo, width=Cm(2.9))
    def line(text, size, bold=False, color=None, before=0, after=2, indent=None):
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT if indent is not None else WD_ALIGN_PARAGRAPH.CENTER
        if indent is not None: p.paragraph_format.left_indent = Cm(indent)
        p.paragraph_format.space_before = Pt(before); p.paragraph_format.space_after = Pt(after)
        r = p.add_run(text); r.font.name = "Times New Roman"; r.font.size = Pt(size); r.bold = bold
        r._element.rPr.rFonts.set(qn("w:eastAsia"), "Times New Roman")
        if color: r.font.color.rgb = RGBColor.from_string(color)
    line("République Algérienne Démocratique et Populaire", 11.5, True, before=6)
    line("Ministère de l'Enseignement Supérieur et de la Recherche Scientifique", 11.5, True)
    line("Université Akli Mohand Oulhadj – Bouira", 15, True, before=14)
    line("Faculté des Sciences Exactes", 12, True)
    line("Département d'Informatique", 12, True)
    line("Master 2 Informatique – Module Big Data", 12, before=10)
    line("Projet Big Data – Groupe 05", 24, True, before=60, after=10)
    line("Financial Fraud Intelligence : analyse des transactions Mobile Money", 13, color="2F5E9B")
    line("avec Apache Spark (PySpark) – jeu de données PaySim", 13, color="2F5E9B", after=0)
    line("Réalisé par :", 12, True, before=70, after=4, indent=6.2)
    for name in ("Amara Sami Anis", "Meziane Akram", "Rezouali Raouf", "Adjal Ziad", "Hamani Mohammed Dhiaeddine"):
        line(f"- {name}", 12, indent=6.2)
    line("Année Universitaire 2026 – 2027", 12, True, before=80)

def set_widths(table, cms):
    # Largeurs de cellule + grille : Word et LibreOffice les respectent ainsi tous les deux
    table.autofit = False
    grid = table._tbl.tblGrid
    for k, gc in enumerate(grid.findall(qn("w:gridCol"))): gc.set(qn("w:w"), str(int(Cm(cms[k]).twips)))
    for row in table.rows:
        for k, cell in enumerate(row.cells): cell.width = Cm(cms[k])

lines = src.read_text(encoding="utf-8-sig").splitlines()
widths = None
i = 0
while i < len(lines):
    ln = lines[i]
    if ln.strip() == "<!--COVER-->":
        cover(); i += 1; continue
    m = re.match(r"<!--widths:([\d.,]+)-->", ln.strip())
    if m:
        widths = [float(x) for x in m.group(1).split(",")]; i += 1; continue
    if ln.strip() == '<div class="pagebreak"></div>':
        doc.add_page_break(); i += 1; continue
    m = re.match(r"!\[(.*?)\]\((.*?)\)(\{width=([\d.]+)\})?", ln.strip())
    if m:
        doc.add_picture(str(base / m.group(2)), width=Cm(float(m.group(4) or 16)))
        doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
        if m.group(1):
            c = doc.add_paragraph(); c.alignment = WD_ALIGN_PARAGRAPH.CENTER
            r = c.add_run(m.group(1)); r.italic = True; r.font.size = Pt(9)
        i += 1; continue
    if ln.startswith("```"):
        i += 1; buf = []
        while i < len(lines) and not lines[i].startswith("```"):
            buf.append(lines[i]); i += 1
        p = doc.add_paragraph(); r = p.add_run("\n".join(buf)); r.font.name = "Consolas"; r.font.size = Pt(8)
        p.paragraph_format.left_indent = Cm(0.5)
        i += 1; continue
    if ln.startswith("|"):
        rows = []
        while i < len(lines) and lines[i].startswith("|"):
            cells = [c.strip() for c in lines[i].strip().strip("|").split("|")]
            if not all(re.fullmatch(r":?-{2,}:?", c) for c in cells): rows.append(cells)
            i += 1
        t = doc.add_table(rows=len(rows), cols=len(rows[0])); t.style = "Light Grid Accent 1"
        for r_i, row in enumerate(rows):
            for c_i, val in enumerate(row[:len(rows[0])]):
                cell = t.cell(r_i, c_i); cell.text = ""
                p = cell.paragraphs[0]; runs(p, val)
                for r in p.runs:
                    r.font.size = Pt(8.5)
                    if r_i == 0: r.bold = True
        if widths: set_widths(t, widths); widths = None
        doc.add_paragraph(); continue
    h = re.match(r"(#{1,4}) (.*)", ln)
    if h:
        doc.add_heading(h.group(2), level=len(h.group(1)) - 1 if len(h.group(1)) > 1 else 0); i += 1; continue
    if re.match(r"\s*[-*] ", ln) or re.match(r"\d+\. ", ln):
        style = "List Bullet" if re.match(r"\s*[-*] ", ln) else "List Number"
        text = re.sub(r"^\d+\. ", "", ln) if style == "List Number" else re.sub(r"^\s*[-*] (\[[ x]\] )?", checkbox, ln)
        i += 1
        while i < len(lines) and lines[i].startswith("  ") and not re.match(r"\s*[-*] ", lines[i]):
            text += " " + lines[i].strip(); i += 1   # suite de l'élément sur la ligne suivante
        runs(doc.add_paragraph(style=style), text.strip()); continue
    if ln.strip():
        # Lignes consécutives = un seul paragraphe (le Markdown est coupé à ~120 colonnes)
        buf = [ln.strip()]; i += 1
        while i < len(lines) and lines[i].strip() and not re.match(r"(#|\||!\[|```|\s*[-*] |\d+\. |<div)", lines[i]):
            buf.append(lines[i].strip()); i += 1
        runs(doc.add_paragraph(), " ".join(buf))
        continue
    i += 1
doc.save(dst)
print("écrit :", dst)
