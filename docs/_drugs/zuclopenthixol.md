---
layout: default
title: Zuclopenthixol
parent: Model Prediction Only (L5)
nav_order: 487
drugbank_id: DB01624
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "Zuclopenthixol"
predicted_indications: ["retinal dystrophy with or without extraocular anomalies", "hydranencephaly (disease)", "congenital disorder of glycosylation with defective fucosylation", "Charcot-Marie-Tooth disease, demyelinating, type 1G", "myopia X-linked", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "syndromic myopia", "myopia 26, X-linked, female-limited", "atypical glycine encephalopathy"]
description: "Zuclopenthixol: predicted new indication Retinal dystrophy with or without extraocular anomalies (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Zuclopenthixol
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

## Zuclopenthixol: Retinal dystrophy with or without extraocular anomalies
{: .text-alpha }

## One-Sentence Summary

Zuclopenthixol is a thioxanthene antipsychotic, originally used to treat schizophrenia.
The TxGNN model predicts it may be effective for **retinal dystrophy with or without extraocular anomalies**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction, so it rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Retinal dystrophy with or without extraocular anomalies |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not available in the data compiled for this report. Based on known pharmacology, zuclopenthixol is a thioxanthene antipsychotic that acts mainly as a dopamine D1/D2 and 5-HT2A receptor antagonist. Its efficacy in schizophrenia comes from this receptor blockade.

For the predicted indication, **no mechanistic link has been established**. Inherited retinal dystrophies are genetically diverse, and nothing in the available data connects dopamine receptor antagonism to their pathophysiology. The TxGNN score (0.9999) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. In addition, drugs in the related phenothiazine class are associated with retinal toxicity, which argues against benefit rather than for it.

Other top-ranked predictions show the same pattern: none has clinical or literature support.

| Rank | Predicted Disease | Score | Assessment |
|------|------|------|------|
| 2 | Hydranencephaly | 0.9999 | Structural congenital brain malformation; no plausible link to dopamine antagonism |
| 3 | Congenital disorder of glycosylation with defective fucosylation | 0.9999 | Glycan biosynthesis disorder; no known drug action on this pathway |
| 4 | Charcot-Marie-Tooth disease, demyelinating, type 1G | 0.9999 | Hereditary neuropathy; no link to myelin maintenance or repair |
| 5 | X-linked myopia | 0.9999 | Retinal dopamine agonism, not antagonism, is considered protective against myopia, so the direction of effect is unfavourable |
| 6 | Perisylvian polymicrogyria with cerebellar hypoplasia and arthrogryposis | 0.9999 | Congenital cortical malformation; no expected benefit |
| 7 | Syndromic myopia | 0.9999 | Same unfavourable direction of effect as above |
| 8 | Myopia 26, X-linked, female-limited | 0.9999 | Monogenic; no link to the underlying gene; antagonism unfavourable |
| 9 | Atypical glycine encephalopathy | 0.9999 | Inborn error of glycine metabolism; no action on this pathway |

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 496189 | Clopixol | Zuclopenthixol decanoate | Inj 200 mg per ml, 1 ml | Yes |
| 390372 | Clopixol | Zuclopenthixol hydrochloride | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-zuclopenthixol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Clopixol, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Clopixol tablets
> Acute and chronic schizophrenia and other psychoses, especially those with symptoms such as hallucinations, delusions, thought disturbances, agitation, restlessness, hostility or aggressiveness.

Source: [Clopixol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Clopixoltabinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 390372; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-zuclopenthixol-1 -->

## Cytotoxicity

Not applicable. Zuclopenthixol is an antipsychotic, not an antineoplastic drug.

## Safety Considerations

- **Retinal toxicity concern**: Phenothiazine-class antipsychotics are associated with retinal toxicity, which is particularly relevant when considering use in retinal disease.
- **Drug Interactions**: No interaction records were found in the data compiled for this report.

Please refer to the package insert for further safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a score from the TxGNN model (deep learning), which may reflect similarities the model learned between related diseases, not biological evidence. There are no clinical trials or publications, no plausible mechanism, and a theoretical safety concern (retinal toxicity).

<!-- review:begin nz-lic-20261106-zuclopenthixol-2 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no clinical trials or publications, no plausible mechanism, and a theoretical safety concern (retinal toxicity). The drug is marketed in New Zealand, and its only licence is valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-zuclopenthixol-2 -->

**To proceed, the following is needed:**
- Mechanistic evidence linking dopamine/5-HT receptor antagonism to inherited retinal dystrophy pathophysiology
- Preclinical or literature evidence in retinal disease models
- Package insert warnings and contraindications from Medsafe, to allow safety screening
- Confirmation of the original mechanism of action data from DrugBank
- Assessment of route and formulation suitability for retinal indications

<!-- review:begin nz-lic-20261031-zuclopenthixol-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Assessment of route and formulation suitability for retinal indications / Clarification of current New Zealand availability, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-zuclopenthixol-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Clarification of current New Zealand availability, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The drug is marketed in New Zealand, and its only licence is valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Clopixol added as a quotation | Added a sourced section | [Clopixol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Clopixoltabinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

