"""Capture d'extraits du notebook exécuté (code + sorties) en PNG via Edge headless."""
import subprocess, nbformat as nbf
from pathlib import Path
from nbconvert import HTMLExporter

ROOT = Path(__file__).resolve().parent.parent
NB = nbf.read(ROOT / "notebooks" / "Mobile_Money_Fraud_Group05.ipynb", as_version=4)
SHOT, TMP = ROOT / "output" / "screenshots", ROOT / "tmp" / "nbshots"
TMP.mkdir(parents=True, exist_ok=True)
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

# nom -> (texte qui identifie la cellule de code, hauteur de capture)
SHOTS = {
    "nb_task1_chargement": ("raw = spark.read.csv", 900),
    "nb_task1_qualite": ("df = build_df(raw).cache()", 1100),
    "nb_task3_par_type": ("agg_type = (df.groupBy", 900),
    "nb_task4_jointures": ("joins = []", 950),
    "nb_task5_sql_q1": ("SQL1 = '''", 1000),
    "nb_task7_sequences": ("w_dest = Window.partitionBy", 1250),
    "nb_task8_performances": ("ACC = lambda d", 1150),
    "nb_task9_regles": ("R = {", 1500),
}
exp = HTMLExporter(); exp.exclude_input_prompt = exp.exclude_output_prompt = True
for name, (needle, h) in SHOTS.items():
    idx = next(i for i, c in enumerate(NB.cells) if c.cell_type == "code" and needle in c.source)
    cells = [NB.cells[idx]]
    if idx > 0 and NB.cells[idx - 1].cell_type == "markdown": cells.insert(0, NB.cells[idx - 1])
    html, _ = exp.from_notebook_node(nbf.v4.new_notebook(cells=cells, metadata=NB.metadata))
    page = TMP / f"{name}.html"; page.write_text(html, encoding="utf-8")
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--hide-scrollbars", f"--screenshot={SHOT / (name + '.png')}",
                    f"--window-size=1300,{h}", page.as_uri()], capture_output=True, timeout=90)
    print(name, (SHOT / f"{name}.png").exists())
