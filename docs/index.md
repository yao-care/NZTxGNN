---
layout: default
title: Drug Repurposing Predictions
nav_order: 1
description: "AI-powered drug repurposing predictions for New Zealand. Evidence-based analysis of approved medicines for potential new therapeutic indications."
permalink: /
---

# Drug Repurposing Predictions — New Zealand

This project uses the TxGNN graph neural network to predict potential new therapeutic uses for medicines approved in New Zealand.

**Disclaimer**: This content is for research purposes only and does not constitute medical advice. All drug repurposing predictions require clinical validation before application.

---

<!-- local-home:start（母目錄 .claude/gen_local_home_20261029.py 產生，勿手改）-->
## New Zealand: what this site covers

This site publishes reports for **{{ site.data.drug_stats.total_drugs }}** medicines on the [Pharmac Community Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) (New Zealand).

### New Zealand medicine data

| Item | Detail |
|------|--------|
| Dataset | Pharmac Community Pharmaceutical Schedule (CPSReporting.xlsx, "Community Medicines" sheet) |
| Publisher | Pharmac |
| Download | <https://schedule.pharmac.govt.nz/latest/CPSReporting.xlsx> |
| Nature of the data | A funding schedule, not a licence register: Medsafe licence status is not included |
| Update | Downloaded again every Monday by an automated workflow; listing status in drug reports is updated from the new file |

Details: [Data Sources]({{ '/sources/' | relative_url }}).

Reports by evidence level:

| Evidence level | Reports | Share |
|---|---|---|
| L1 | {{ site.data.drug_stats.level_counts.L1 }} | {{ site.data.drug_stats.level_counts.L1 | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |
| L2 | {{ site.data.drug_stats.level_counts.L2 }} | {{ site.data.drug_stats.level_counts.L2 | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |
| L3 | {{ site.data.drug_stats.level_counts.L3 }} | {{ site.data.drug_stats.level_counts.L3 | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |
| L4 | {{ site.data.drug_stats.level_counts.L4 }} | {{ site.data.drug_stats.level_counts.L4 | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |
| L5 | {{ site.data.drug_stats.level_counts.L5 }} | {{ site.data.drug_stats.level_counts.L5 | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |
{% assign na = site.data.drug_stats.total_drugs | minus: site.data.drug_stats.level_counts.L1 | minus: site.data.drug_stats.level_counts.L2 | minus: site.data.drug_stats.level_counts.L3 | minus: site.data.drug_stats.level_counts.L4 | minus: site.data.drug_stats.level_counts.L5 %}{% if na > 0 %}| N/A | {{ na }} | {{ na | times: 100.0 | divided_by: site.data.drug_stats.total_drugs | round: 1 }}% |{% endif %}

12 predicted drug–disease pairs on this site appear on no other of the 30 TxGNN sites.

### Highest evidence levels on this site

| Medicine | Evidence level |
|---|---|
| [Acetylcysteine](/drugs/acetylcysteine/) | L1 |
| [Bendamustine](/drugs/bendamustine/) | L1 |
| [Bupropion](/drugs/bupropion/) | L1 |
| [Busulfan](/drugs/busulfan/) | L1 |
| [Clomipramine](/drugs/clomipramine/) | L1 |
| [Doxorubicin](/drugs/doxorubicin/) | L1 |
| [Tacrolimus](/drugs/tacrolimus/) | L1 |
| [Dapsone](/drugs/dapsone/) | L1 |
| [Ketamine](/drugs/ketamine/) | L1 |
| [Diazepam](/drugs/diazepam/) | L2 |

### Medicines covered only by this site among the 30 TxGNN sites

| Medicine | Evidence level |
|---|---|
| [Disopyramide Phosphate](/drugs/disopyramide-phosphate/) | L5 |
| [Saccharin](/drugs/saccharin/) | L5 |

<!-- local-home:end -->

<!-- home-lists:start（母目錄 .claude/gen_home_lists_20261214.py 產生，勿手改；清單內容由 docs/_data/local_facts.json 經 Liquid 帶入，資料檔重算後自動更新）-->
### Medicines with the most Pharmac Schedule items in these data

| Medicine | Pharmac Schedule items | Evidence level |
|---|---|---|
{% for d in site.data.local_facts.top_licensed %}| [{{ d.t }}]({{ d.u | relative_url }}) | {{ d.lt }} | {{ d.l }} |
{% endfor %}
{% if site.data.local_facts.recent_licence_reviews.size > 0 %}
### Latest corrections in the review logs

Facts on a report page that were checked against the Pharmac Pharmaceutical Schedule and corrected; each page lists its corrections in its Review Log.

| Medicine | Corrected on |
|---|---|
{% for d in site.data.local_facts.recent_licence_reviews limit: 8 %}| [{{ d.t }}]({{ d.u | relative_url }}) | {{ d.d }} |
{% endfor %}{% endif %}
<!-- home-lists:end -->

## More about this site

How the predictions are made is on [Methodology]({{ '/methodology/' | relative_url }}); the data behind them on [Data Sources]({{ '/sources/' | relative_url }}); the FHIR R4 API and open data files on [Downloads]({{ '/downloads/' | relative_url }}); the developer and contact details on [About]({{ '/about/' | relative_url }}).
