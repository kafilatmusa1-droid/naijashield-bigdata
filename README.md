# NaijaShield: Big Data cyber-attack analytics for Nigerian infrastructure

Pipeline: CIC-IDS2017 network flows -> Kafka -> HDFS -> Spark (SQL, MLlib) -> Plotly Dash dashboard.

## Contents
- `notebooks/NaijaShield_BigData.ipynb`: full pipeline, runs in Google Colab
- `src/06_dashboard.py`: interactive dashboard, runs on your own computer
- `results/`: CSV outputs used by the dashboard
- `requirements.txt`: Python packages for the dashboard

## Run the dashboard (on your own computer)
1. Install Python 3.10 or newer.
2. Open a terminal in this folder and run:
   pip install -r requirements.txt
3. Run:
   python src/06_dashboard.py --data-dir results
4. Open http://127.0.0.1:8050 in a browser.

## Run the full pipeline (Google Colab)
1. Open `notebooks/NaijaShield_BigData.ipynb` in Google Colab.
2. Choose Runtime > Change runtime type > Python 3, CPU.
3. Run the cells in order from top to bottom. The dataset is downloaded from Hugging Face inside Colab.

Expected time on a free Colab runtime: several hours for the full dataset.

## Notes
- The asset registry (150 assets, 10 cities) is simulated.
- Timestamps are reconstructed from row order over five days.
- The live Kafka stream needs Kafka running in Colab and is not part of the laptop dashboard.

## Data
CIC-IDS2017, parquet version by rdpahalavan on Hugging Face. Please cite the original CIC-IDS2017 paper.

## Team

| S/N | Registration number | Remark |
|---|---|---|
| 1 | P25EGCP8001 | Group Leader |
| 2 | P25EGCP8084 | |
| 3 | P25EGCP8030 | |
| 4 | P25EGCP8054 | |
| 5 | P25EGCP8051 | |
| 6 | P25EGCP8002 | |
| 7 | P25EGCP8045 | |
| 8 | P25EGCP8064 | |
| 9 | Zilzani Abdullahi | |
