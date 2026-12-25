---
layout: default
title: Teriparatide
parent: Model Prediction Only (L5)
nav_order: 445
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "TERIPARATIDE"
predicted_indications: ["duodenal ulcer (disease)", "non-syndromic esophageal malformation", "duodenal obstruction", "duodenogastric reflux", "esophageal disease", "Worth syndrome", "autosomal dominant neovascular inflammatory vitreoretinopathy", "succinyl-CoA:3-ketoacid CoA transferase deficiency", "amenorrhea (disease)"]
description: "Teriparatide: predicted new indication Duodenal ulcer (disease) (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Teriparatide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Teriparatide: Duodenal ulcer (disease)
{: .text-alpha }

## One-Sentence Summary

Teriparatide is a parathyroid hormone fragment (PTH 1-34) that was originally used to treat osteoporosis in patients at high risk of fracture.
The TxGNN model predicts it may be effective for **duodenal ulcer**, but there are **0 clinical trials** and **0 publications** supporting this prediction.
It is a model-only signal with no plausible mechanistic link, so we recommend **Hold**.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Duodenal ulcer (disease) |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for teriparatide: "Endogenous 84-amino acid parathyroid hormone (PTH) is the primary regulator of calcium and phosphate metabolism in bone and kidney. Physiological actions of PTH include regulation of bone metabolism, renal tubular reabsorption of calcium and phosphate, and intestinal calcium absorption. […] The biological actions of PTH and teriparatide are mediated through binding to specific high-affinity cell-surface receptors." ([DailyMed: Bonsity (teriparatide) prescribing information, Alvogen Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2d0c89a2-3849-adf6-007d-aeca21cf417c), label version 2026-08-31; accessed 2026-11-19.) Pharmacology data show that teriparatide is a peptide agonist of the **PTH1 receptor (PTH1R)** and also binds the PTH2 receptor. By activating PTH1R it stimulates osteoblast-mediated bone formation, which is why it is used for osteoporosis in patients at high fracture risk.

The prediction is **not well supported**. Bone formation through PTH1R has no known role in healing the gastroduodenal mucosa. The high TxGNN score (0.9986) comes from the TxGNN model (deep learning), with no clinical or literature backing. It may reflect similarities the model learned between related diseases, not biological evidence. Osteoporosis and duodenal ulcer are unrelated diseases, so the original indication gives no mechanistic reason to expect efficacy here.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2670399 | Teriparatide - Teva | Teriparatide | Inj 250 mcg per ml, 2.4 ml | Yes |
| 2724324 | Forteo | Teriparatide | Inj 250 mcg per ml, 2.4 ml | Yes |
| 2735768 | Teriparatide Teva | Teriparatide | Inj 250 mcg per ml, 2.4 ml | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Any future use would therefore depend on obtaining a product through other channels.

<!-- review:begin nz-lic-20261106-teriparatide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both licences are for single-ingredient injectable products, and neither is currently valid. Any future use would therefore depend on obtaining a product through other channels." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-teriparatide-1 -->

---

<!-- review:begin nz-pk-20261224-teriparatide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for teriparatide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "The pharmacokinetic parameters of teriparatide following single subcutaneous administration of teriparatide injection in patients with osteoporosis are shown in Table 2." |

Source: [DailyMed: teriparatide prescribing information, Alvogen, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1b007339-dd0d-f019-5e0a-9b1b0f75011c), label version 2026-08-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-teriparatide-1 -->

<!-- review:begin nz-lsmpc-20261225-teriparatide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Teriparatide-Teva, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Teriparatide-Teva, in combination with calcium and vitamin D, is indicated for the treatment of osteoporosis in postmenopausal women and in men at high risk of fracture (see 5.1 Pharmacodynamic properties - Clinical Efficacy and Safety).
> Teriparatide-Teva is indicated for the treatment of osteoporosis associated with sustained systemic glucocorticoid therapy in women and men at high risk for fracture (see 5.1 Pharmacodynamic properties - Clinical Efficacy and Safety).

Source: [Teriparatide-Teva — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/TeriparatideTevainj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2670399; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-teriparatide-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (these come from graph edges, not from package insert text): hypotensive disorder, hypercalcaemia, nephrocalcinosis, phosphorus metabolism disease, bone osteosarcoma, bone Paget disease, juvenile Paget disease, osteomalacia, rickets, urolithiasis, renal osteodystrophy, osteitis fibrosa, and hyperparathyroidism.
- **Drug interactions** (8 records, including 2 receptor-target entries):
  - Moderate: topical calcitriol, topical calcipotriol, digoxin, digitoxin
  - Minor: hydrochlorothiazide, furosemide

Package insert warnings and contraindications were not available for this report. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The duodenal ulcer prediction is supported only by a model score. It should not be pursued further.

**Other predicted indications (for context):**
- **Pregnancy-associated osteoporosis (rank 8, evidence level L3, Proceed with Guardrails):** This is the best-supported lead. It extends the approved bone-formation mechanism and has about 20 publications, including systematic reviews and teriparatide cohort studies. The evidence is observational, with no RCTs.
- **Amenorrhoea (rank 10, evidence level L4):** The link is indirect, through bone loss in functional hypothalamic amenorrhoea. Teriparatide would not treat the amenorrhoea itself.
- **Worth syndrome (rank 6):** Teriparatide may be counterproductive because the condition already involves high bone mass.

**To proceed, the following is needed:**
- Evaluate pregnancy-associated osteoporosis as a separate candidate, with specialist guardrails (lactation stopped, postpartum use only, duration limits).
- Obtain the Medsafe package insert to complete the safety screening, which is currently blocked.
- Add detailed mechanism-of-action data from DrugBank.

<!-- review:begin nz-lic-20261106-teriparatide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Obtain the Medsafe package insert to complete the safety screening, which is currently blocked. / Confirm product availability, since both New Zealand licences are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-teriparatide-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both licences are for single-ingredient injectable products, and neither is currently valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Confirm product availability, since both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action text is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Bonsity (teriparatide) prescribing information, Alvogen Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2d0c89a2-3849-adf6-007d-aeca21cf417c) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: teriparatide prescribing information, Alvogen, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1b007339-dd0d-f019-5e0a-9b1b0f75011c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Teriparatide-Teva added as a quotation | Added a sourced section | [Teriparatide-Teva — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/TeriparatideTevainj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

