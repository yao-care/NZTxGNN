---
layout: default
title: Loperamide
parent: Model Prediction Only (L5)
nav_order: 276
drugbank_id: DB00836
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "Loperamide"
predicted_indications: ["acute contagious conjunctivitis", "amebic dysentery", "conjunctivitis", "gastroduodenitis", "pseudomembranous conjunctivitis", "serous conjunctivitis except viral", "conjunctival folliculosis", "parasitic conjunctivitis", "chronic follicular conjunctivitis", "Angelucci syndrome"]
description: "Loperamide: predicted new indication Acute contagious conjunctivitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Loperamide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Loperamide: Acute contagious conjunctivitis
{: .text-alpha }

## One-Sentence Summary

Loperamide is a peripheral opioid-receptor drug originally used to treat diarrheal disease and dysentery.
The TxGNN model predicts it may be effective for **acute contagious conjunctivitis**, but there are **0 clinical trials** and **0 publications** supporting this prediction.
The prediction rests on a TxGNN model (deep learning) score alone and should be treated as a computational hypothesis, not as evidence of benefit.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Acute contagious conjunctivitis |
| TxGNN Prediction Score | 0.9997 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for loperamide: "In vitro and animal studies show that loperamide hydrochloride acts by slowing intestinal motility and by affecting water and electrolyte movement through the bowel. Loperamide binds to the opiate receptor in the gut wall." ([DailyMed: loperamide hydrochloride prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3310a3c2-389a-4b27-a478-67c905789854), label version 2026-11-13; accessed 2026-11-19.) Pharmacology data show that loperamide acts on the mu (μ) opioid receptor (OPRM1), and it is used to treat diarrhea. It acts mainly on the gut, where it slows motility.

The link to conjunctivitis is weak. Conjunctivitis is an infectious or inflammatory eye condition, and loperamide has no known anti-infective or anti-inflammatory action. A topical eye formulation of a gut-restricted opioid has no plausible rationale. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The other top-ranked predictions are mostly other conjunctivitis subtypes (pseudomembranous, serous, parasitic, chronic follicular, conjunctival folliculosis, and Angelucci syndrome), and none has trial or literature support. The two predictions with some literature are:

- **Amebic dysentery (rank 2, score 0.9995, L4):** Loperamide relieves diarrhea symptoms but does not treat the amoebic infection. A case report describes fulminant amoebic colitis after heavy loperamide use, which is a safety concern, not efficacy evidence.
- **Gastroduodenitis (rank 4, score 0.9977, L4):** Loperamide has no known anti-inflammatory action. The only publication is a case report of loperamide-induced respiratory depression in severe gastrointestinal inflammation, which is also a safety signal.

A cationic amphiphilic drug profile has been linked to anti-SARS-CoV-2 activity in drug repurposing screens (a preprint). This is not relevant to conjunctivitis and does not support the prediction.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for the top-ranked prediction (acute contagious conjunctivitis).

For context, the literature found for other predicted indications is listed below. These items are not evidence for the primary prediction.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [3893119](https://pubmed.ncbi.nlm.nih.gov/3893119/) | 1985 | Review | Am J Med | Reviews non-fluid therapy and chemoprophylaxis of acute diarrhea; oral fluids are the cornerstone of treatment (amebic dysentery prediction) |
| [17241255](https://pubmed.ncbi.nlm.nih.gov/17241255/) | 2007 | Case report | J Travel Med | Fulminant amoebic colitis (toxic megacolon) in a patient with heavy loperamide use; anti-motility agents may worsen the course |
| [41924411](https://pubmed.ncbi.nlm.nih.gov/41924411/) | 2026 | Case report | Cureus | Loperamide-induced respiratory depression in severe GI inflammation after chemotherapy, with increased systemic absorption when the gut barrier is damaged |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2365545 | Diamide Relief | Loperamide hydrochloride | Cap 2 mg | Yes |
| 2184427 | Nodia | Loperamide hydrochloride | Tab 2 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-loperamide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nodia, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Nōdia is indicated for the symptomatic control of acute and chronic diarrhoea. In patients with an ileostomy, colostomy or other intestinal resection it can be used to reduce the number and volume of stools and to harden their consistency.

Source: [Nodia — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nodiatab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2184427; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-loperamide-1 -->

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text):** liver disease, gallbladder disease, paralytic ileus, intestinal obstruction, familial visceral myopathy, dysentery, diarrheal disease, infectious diarrheal disease, intestinal infectious disease.
- **Safety signals from the literature:**
  - Anti-motility use has been associated with toxic megacolon in infectious colitis, including amoebic colitis.
  - Increased systemic absorption with a damaged gut barrier can cause central opioid effects, including respiratory depression.
- **Drug Interactions:** The only interaction record is the pharmacological target, the mu opioid receptor (OPRM1). No drug-drug interaction data are available.

Please refer to the package insert for full safety information, as label warnings and contraindications were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction has no clinical trials, no literature, and no plausible mechanism. The literature found for other predicted indications points to safety concerns, not benefit.

**To proceed, the following is needed:**
- Mechanism of action data, to assess any biological link to conjunctivitis
- Medsafe package insert warnings and contraindications, which are required for safety screening
- Any preclinical or clinical evidence for an ocular effect, which does not currently exist
- Assessment of route compatibility, since no ocular formulation is available

<!-- review:begin nz-lic-20261106-loperamide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Assessment of route compatibility, since no ocular formulation is available / Current New Zealand regulatory status, since both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-loperamide-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Current New Zealand regulatory status, since both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: loperamide hydrochloride prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3310a3c2-389a-4b27-a478-67c905789854) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nodia added as a quotation | Added a sourced section | [Nodia — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nodiatab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

