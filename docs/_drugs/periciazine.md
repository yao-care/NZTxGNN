---
layout: default
title: Periciazine
parent: Model Prediction Only (L5)
nav_order: 357
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
description: "Periciazine: predicted new indication Migraine disorder (evidence level L5). Approved use: Not recorded in the New Zealand licence data (the approved indication…"
monitor_inn: "periciazine"
predicted_indications: ["migraine disorder", "migraine with brainstem aura", "atrophoderma vermiculata", "dysthymic disorder", "ulerythema ophryogenesis"]
---

# Periciazine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Periciazine: From Psychosis and Severe Behavioural Disturbance to Migraine Disorder
{: .text-alpha }

## One-Sentence Summary

Periciazine is a phenothiazine antipsychotic (brand name Neulactil), used for schizophrenia and other psychoses and for short-term management of severe anxiety, agitation and impulsive behaviour.
The TxGNN model predicts it may be effective for **migraine disorder**, but this is a computational prediction only, with **0 clinical trials** and **0 publications** currently supporting it.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the New Zealand licence data (the approved indication text is empty). Pharmacology reference data describes schizophrenia and other psychoses, and short-term adjunctive management of severe anxiety, psychomotor agitation and violent or dangerously impulsive behaviour |
| Predicted New Indication | Migraine disorder |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not available for periciazine. Based on known information, it is a phenothiazine antipsychotic with dopamine D2 antagonism, plus antihistaminic, anticholinergic and alpha-adrenergic blocking activity. The pharmacology data compiled for this report links it to the dopamine D1 receptor (DRD1), though the source notes that no peer-reviewed data could be found to map a primary molecular target.

Other phenothiazines, such as chlorpromazine and prochlorperazine, are used for acute migraine, mainly for headache and nausea relief through D2 blockade. A class-level mechanistic rationale for periciazine in migraine is therefore plausible. However, no periciazine-specific clinical or literature evidence was found, so the high score remains a model output.

**Other predictions in the top six (all L5, all Hold):**

| Rank | Predicted Indication | Score | Comment |
|------|------|------|------|
| 2 | Migraine with brainstem aura | 0.9984 | A subtype of migraine. The score likely reflects ontology proximity to the parent term, not independent evidence |
| 3 | Atrophoderma vermiculata | 0.9936 | No plausible mechanistic link. Likely a TxGNN model (deep learning) artifact |
| 4 | Dysthymic disorder | 0.9925 | Speculative. Periciazine has no established antidepressant role, and older antipsychotics carry a tolerability burden in chronic mood disorders |
| 6 | Ulerythema ophryogenesis | 0.9916 | No pharmacological rationale. Likely driven by similarity to other follicular skin disorders |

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
| 254673 | Neulactil | Pericyazine | Tab 10 mg | Yes |
| 254665 | Neulactil | Pericyazine | Tab 2.5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-periciazine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Neulactil, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Periciazine is indicated:
> 1. In adults with schizophrenia or other psychoses, for the treatment of symptoms or prevention of relapse.
> 2. In anxiety, psychomotor agitation, violent or dangerously impulsive behaviour. periciazine is used as an adjunct to the short-term management of these conditions.

Source: [Neulactil — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/Neulactiltab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 254665; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-periciazine-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction query completed with one entry. It is a pharmacology record of periciazine acting on the dopamine D1 receptor, not a drug-drug interaction with a severity level.

Please refer to the package insert for warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN score and a class-level argument from other phenothiazines. There are no trials or publications for periciazine in migraine.

<!-- review:begin nz-lic-20261106-periciazine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no trials or publications for periciazine in migraine, and both New Zealand licences are cancelled, so no product is currently marketed." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-periciazine-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data for periciazine, for example from DrugBank
- Periciazine-specific clinical or literature evidence in migraine, and a comparison with established phenothiazine use
- Confirmation of the original approved indications, as the licence data holds none
- Route and formulation compatibility assessment, and a review of the market

<!-- review:begin nz-lic-20261106-periciazine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Route and formulation compatibility assessment, and a review of the market and supply situation given the cancelled licences" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-periciazine-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "and supply situation given the cancelled licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and both New Zealand licences are cancelled, so no product is currently marketed" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Neulactil added as a quotation | Added a sourced section | [Neulactil — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/Neulactiltab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

