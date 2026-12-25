---
layout: default
title: Finasteride
parent: Model Prediction Only (L5)
nav_order: 201
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "FINASTERIDE"
predicted_indications: ["Ambras type hypertrichosis universalis congenita", "hypertrichosis (disease)", "malformation syndrome with odontal and/or periodontal component", "syndrome with a Dandy-Walker malformation as major feature", "isolated genetic hair shaft abnormality", "familial isolated trichomegaly"]
description: "Finasteride: predicted new indication Ambras type hypertrichosis universalis congenita (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Finasteride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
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

## Finasteride: Ambras type hypertrichosis universalis congenita
{: .text-alpha }

## One-Sentence Summary

Finasteride was originally used to treat benign prostatic hyperplasia (BPH).
The TxGNN model predicts it may be effective for **Ambras type hypertrichosis universalis congenita**,
but **no clinical trials and no publications** currently support this prediction, so it rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Ambras type hypertrichosis universalis congenita |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for finasteride: "The development and enlargement of the prostate gland is dependent on the potent androgen, 5α-dihydrotestosterone (DHT). Type II 5α-reductase metabolizes testosterone to DHT in the prostate gland, liver and skin. […] Finasteride is a competitive and specific inhibitor of Type II 5α-reductase with which it slowly forms a stable enzyme complex." ([DailyMed: Proscar (finasteride) prescribing information, Organon LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6f988153-fc74-4ca4-b29a-111f750c4a4b), label version 2026-03-18; accessed 2026-11-19.) Based on known information, finasteride is a 5-alpha-reductase type II inhibitor that lowers dihydrotestosterone (DHT). This is the basis for its efficacy in BPH and its established use in androgenetic alopecia.

The link to Ambras syndrome is weak. Ambras syndrome is a congenital, genetically driven hypertrichosis (a chromosome 8q22 rearrangement affecting TRPS1 regulation), and its hair overgrowth is not known to depend on DHT. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence, so the mechanistic rationale is speculative.

Five other predictions were also generated, all with scores above 99%: hypertrichosis, a malformation syndrome with dental/periodontal involvement, a Dandy-Walker malformation syndrome, isolated genetic hair shaft abnormality, and familial isolated trichomegaly. None has clinical trial support. Only hypertrichosis has any retrieved literature, and that literature is indirect (see below). The mechanistic links for all of them are weak.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

No literature was retrieved for Ambras syndrome itself. For the second-ranked prediction, **hypertrichosis**, four papers were retrieved. None shows finasteride efficacy in hypertrichosis:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12223963](https://pubmed.ncbi.nlm.nih.gov/12223963/) | 2002 | Review | Annales de Dermatologie et de Vénéréologie | Hypertrichosis is hair growth in non-androgen-dependent areas, unlike hirsutism. Causes in adults include drugs (minoxidil, ciclosporin, diazoxide, corticosteroids), porphyria, anorexia and paraneoplastic disease. |
| [10330884](https://pubmed.ncbi.nlm.nih.gov/10330884/) | 1999 | Review | Therapeutische Umschau | Reviews new treatments for androgenetic alopecia and hirsutism, including oral therapy for male pattern hair loss. |
| [12942187](https://pubmed.ncbi.nlm.nih.gov/12942187/) | 2003 | Review | Der Hautarzt | Finasteride is cited for male pattern hair loss, and laser hair removal for hypertrichosis and hirsutism. |
| [12444520](https://pubmed.ncbi.nlm.nih.gov/12444520/) | 2002 | Methods/Diagnostic tool | Der Hautarzt | Describes TrichoScan, a digital hair analysis tool for monitoring hair loss and treatment response. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2522756 | Ricit | Finasteride | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-finasteride-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for finasteride. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In a study of 15 healthy young subjects, the mean bioavailability of finasteride 5-mg tablets was 63% (range 34 to 108%), based on the ratio of area under the curve (AUC) relative to an intravenous (IV) reference dose. Maximum finasteride plasma concentration averaged 37 ng/mL (range, 27 to 49 ng/mL) and was reached 1 to 2 hours postdose." |
| Distribution | "Mean steady-state volume of distribution was 76 liters (range, 44 to 96 liters). Approximately 90% of circulating finasteride is bound to plasma proteins." |
| Metabolism | "Finasteride is extensively metabolized in the liver, primarily via the cytochrome P450 3A4 enzyme subfamily. Two metabolites, the t-butyl side chain monohydroxylated and monocarboxylic acid metabolites, have been identified that possess no more than 20% of the 5α-reductase inhibitory activity of finasteride." |
| Excretion | "In healthy young subjects (n=15), mean plasma clearance of finasteride was 165 mL/min (range, 70 to 279 mL/min) and mean elimination half-life in plasma was 6 hours (range, 3 to 16 hours). Following an oral dose of 14 C-finasteride in man (n=6), a mean of 39% (range, 32 to 46%) of the dose was excreted in the urine in the form of metabolites; 57% (range, 51 to 64%) was excreted in the feces." |

Source: [DailyMed: finasteride prescribing information, Aphena Pharma Solutions - Tennessee, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=845cad9c-c50d-4c98-8df8-893d1241836a), label version 2022-03-03; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-finasteride-1 -->

<!-- review:begin nz-lsmpc-20261225-finasteride-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ricit, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ricit 5mg film coated tablets are indicated for the treatment and control of benign prostatic hyperplasia (BPH) and for the prevention of urologic events to;
> • Reduce the risk of acute urinary retention

Source: [Ricit — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Finasteridetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2522756; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-finasteride-1 -->

## Safety Considerations

- **Contraindications (knowledge graph, not label text)**: liver disease and gallbladder disease.
- **Pregnancy**: finasteride is contraindicated in pregnancy because of the risk of abnormal male fetal genital development.
- **Drug Interactions**: 100 potential interactions were identified, but none has a severity level assigned. Examples include calcitriol, doxycycline, clotrimazole, dolasetron, famotidine, acetylsalicylic acid, bupropion, omeprazole, metformin and morphine.

Please refer to the package insert for further safety information. The insert's warnings and contraindications were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials. The only retrieved literature is general, indirect hypertrichosis material. The proposed mechanism is also biologically weak, since the target conditions are not DHT-driven.

<!-- review:begin nz-lic-20261031-finasteride-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The proposed mechanism is also biologically weak, since the target conditions are not DHT-driven. In addition, the only New Zealand licence is cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-finasteride-1 -->

**To proceed, the following is needed:**
- Mechanism of action data (for example from DrugBank) to assess the pathway link
- The Medsafe package insert, to complete warnings and contraindications and allow safety screening
- Preclinical or case-level evidence of a DHT-dependent mechanism in the target condition
- Route and formulation compatibility assessment for the new indication

<!-- review:begin nz-lic-20261106-finasteride-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Route and formulation compatibility assessment for the new indication / Review of the cancelled licence status and its implications for local availability" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-finasteride-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "In addition, the only New Zealand licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Review of the cancelled licence status and its implications for local availability" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Proscar (finasteride) prescribing information, Organon LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6f988153-fc74-4ca4-b29a-111f750c4a4b) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: finasteride prescribing information, Aphena Pharma Solutions - Tennessee, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=845cad9c-c50d-4c98-8df8-893d1241836a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ricit added as a quotation | Added a sourced section | [Ricit — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Finasteridetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

