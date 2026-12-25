---
layout: default
title: Dantrolene
parent: Model Prediction Only (L5)
nav_order: 133
evidence_level: L5
indication_count: 7
monitor_inn: "DANTROLENE"
predicted_indications: ["moderate multiminicore disease with hand involvement", "King-Denborough syndrome", "congenital multicore myopathy with external ophthalmoplegia", "central core myopathy", "hypokalemic periodic paralysis", "thyrotoxic periodic paralysis", "myopathy, centronuclear"]
last_modified_at: 2026-11-19
description: "Dantrolene: predicted new indication moderate multiminicore disease with hand involvement (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Dantrolene
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Dantrolene: ryanodine receptor-targeting skeletal muscle relaxant → moderate multiminicore disease with hand involvement
{: .text-alpha }

## One-Sentence Summary

Dantrolene is a skeletal muscle relaxant that is marketed in New Zealand. The TxGNN model predicts it may be relevant to **moderate multiminicore disease with hand involvement**, with a score of **0.9990**. The data compiled for this report contain **no clinical trials and no publications** for this disease, so the prediction rests on the model score and mechanistic plausibility alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | moderate multiminicore disease with hand involvement |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for dantrolene: "In isolated nerve-muscle preparation, dantrolene has been shown to produce relaxation by affecting the contractile response of the muscle at a site beyond the myoneural junction. In skeletal muscle, dantrolene dissociates the excitation-contraction coupling, probably by interfering with the release of Ca ++ from the sarcoplasmic reticulum." ([DailyMed: Ryanodex Dantrolene Sodium (dantrolene sodium) prescribing information, Eagle Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8f7b3ac0-604d-4c78-b545-5e0f8ea3d698), label version 2024-10-30; accessed 2026-11-19.) Multiminicore disease is commonly associated with variants in *RYR1* or *SEPN1*. Dantrolene is a muscle relaxant that acts on skeletal muscle calcium release, so forms of the disease caused by *RYR1* variants could plausibly respond to *RYR1* modulation.

This is only a prediction. The high TxGNN score reflects network proximity between the drug and the disease, not clinical evidence. The *SEPN1*-related forms have no obvious link to dantrolene's target. No study in the compiled data has tested dantrolene in this disease.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2648946 | Dantrium S29 | Dantrolene | Cap 25 mg | Yes |
| 252417 | Dantrium | Dantrolene | Cap 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Both are single-ingredient products. The local data record no indication text for them.

<!-- review:begin nz-lsmpc-20261225-dantrolene-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Dantrium, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> DANTRIUM is indicated in controlling the manifestations of clinical spasticity resulting from serious chronic disorders such as spinal cord injury, stroke, cerebral palsy, or multiple sclerosis. It is of particular benefit to the patient whose functional rehabilitation has been retarded by the sequelae of spasticity. Such patients must have presumably reversible spasticity where relief of spasticity will aid in restoring residual function. There is no evidence that patients with contractures will benefit.

Source: [Dantrium — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dantriumcap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 252417; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-dantrolene-1 -->

## Safety Considerations

- **Conditions flagged for caution (not label text):** liver disease, gallbladder disease, myopathy, muscular disease, skeletal muscle disease, familial periodic paralysis, lung disease, and a rare pulmonary disease. Because the predicted disease is itself a muscle disease, the flags for myopathy and muscular disease need careful review before any use here.
- **Drug interactions:** 72 interactions are recorded. The first 20 returned include:
  - **Major:** morphine, liposomal morphine.
  - **Moderate:** dronabinol, metoclopramide, nabilone, naltrexone, opium, sibutramine, ethanol, promethazine.
  - **Unknown severity:** pantoprazole, metformin, omeprazole, lansoprazole, simvastatin, ranitidine, famotidine, glipizide, clarithromycin, clopidogrel.
  - Concomitant central nervous system depressants deserve particular attention.

Please refer to the package insert for label warnings and contraindications, which are not available in the compiled data.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence level is L5. The score is high, but there are no trials or publications on this disease, and the mechanistic link is only plausible for *RYR1*-related forms.

**To proceed, the following is needed:**
- Mechanism of action data for dantrolene
- Package insert warnings and contraindications from Medsafe
- Evidence that dantrolene benefits patients with this disease, such as case series, functional studies in *RYR1*-mutant models, or a pilot trial
- Genetic stratification (*RYR1* versus *SEPN1*) to identify the patients who might benefit
- A safety review of dantrolene in patients with underlying muscle disease and liver impairment

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ryanodex Dantrolene Sodium (dantrolene sodium) prescribing information, Eagle Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8f7b3ac0-604d-4c78-b545-5e0f8ea3d698) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Dantrium added as a quotation | Added a sourced section | [Dantrium — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dantriumcap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

