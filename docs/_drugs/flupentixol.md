---
layout: default
title: Flupentixol
parent: Model Prediction Only (L5)
nav_order: 209
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "flupentixol"
predicted_indications: ["retinal dystrophy with or without extraocular anomalies", "Charcot-Marie-Tooth disease, demyelinating, type 1G", "congenital disorder of glycosylation with defective fucosylation", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "hydranencephaly (disease)", "myopia X-linked", "syndromic myopia", "myopia 26, X-linked, female-limited", "atypical glycine encephalopathy"]
description: "Flupentixol: predicted new indication Retinal dystrophy with or without extraocular anomalies (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Flupentixol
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

## Flupentixol: Retinal dystrophy with or without extraocular anomalies
{: .text-alpha }

## One-Sentence Summary

Flupentixol is a thioxanthene antipsychotic originally used to treat schizophrenia.
The TxGNN model predicts it may be effective for **retinal dystrophy with or without extraocular anomalies**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction, so it rests on a computational prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Retinal dystrophy with or without extraocular anomalies |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not available for this report. Based on known pharmacology, flupentixol is a thioxanthene antipsychotic that binds dopamine receptors (D1, D2, D3 and D5). Its efficacy in schizophrenia is established, and it is also described as being used for depression.

No plausible mechanistic link to inherited retinal degeneration is supported by the data compiled for this report. The very high TxGNN score (0.9999) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. Retinal dystrophies are typically driven by genetic defects in photoreceptor or retinal pigment epithelium function, and nothing here suggests that dopamine receptor antagonism would address them. The prediction should therefore be regarded as a hypothesis-generating signal and not as evidence of benefit.

Other high-scoring predictions for this drug show the same pattern. They include Charcot-Marie-Tooth disease type 1G, congenital disorder of glycosylation with defective fucosylation, perisylvian polymicrogyria, hydranencephaly, several forms of myopia and atypical glycine encephalopathy. All are at evidence level L5, with no trials or literature. The myopia forms have only a speculative, indirect link through retinal dopamine in eye growth, and the direction of effect for an antagonist is unclear.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 437271 | Fluanxol | Flupenthixol decanoate | Inj 100 mg per ml, 1 ml | Yes |
| 437298 | Fluanxol | Flupenthixol decanoate | Inj 20 mg per ml, 1 ml | Yes |
| 437301 | Fluanxol | Flupenthixol decanoate | Inj 20 mg per ml, 2 ml | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-flupentixol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Fluanxol, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Fluanxol Depot injection
> Fluanxol injection is a depot neuroleptic preparation and is indicated in the treatment and maintenance of schizophrenic patients, especially those who are unreliable in taking the medicine prescribed for them.

Source: [Fluanxol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Fluanxolinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 437271; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-flupentixol-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available for this report, and no contraindications were found in the knowledge graph. Please refer to the package insert for safety information.

**Pharmacological interactions (receptor targets):** The data lists flupentixol's binding to the human dopamine D1, D2, D3 and D5 receptors. These are pharmacological targets, not drug-drug interaction severity ratings, and no graded interaction levels were provided.

**Other observation:** In drug repurposing screens, flupentixol showed anti-SARS-CoV-2 activity. This is attributed to its cationic amphiphilic nature and a possible induction of phospholipidosis, which is a preclinical signal and not a clinical benefit.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score but no clinical trials, no publications and no plausible mechanistic link to retinal dystrophy.

**To proceed, the following is needed:**
- Mechanism of action data (MOA) from DrugBank, to allow a proper mechanistic analysis
- Package insert warnings and contraindications from Medsafe, which are required before any safety screening
- Preclinical or mechanistic evidence linking dopamine receptor antagonism to the retinal dystrophy phenotype
- A review of the available routes of administration, if development is considered

<!-- review:begin nz-lic-20261106-flupentixol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "A review of the cancelled New Zealand authorizations, and of the available routes of administration, if development is considered" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-flupentixol-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "of the cancelled New Zealand authorizations, and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Fluanxol added as a quotation | Added a sourced section | [Fluanxol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Fluanxolinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

