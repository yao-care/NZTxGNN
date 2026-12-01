---
layout: default
title: Acetic Acid
parent: Model Prediction Only (L5)
nav_order: 16
evidence_level: L5
indication_count: 9
monitor_inn: "acetic acid"
predicted_indications: ["post-bacterial disorder", "postinfectious vasculitis", "post-infectious syndrome", "Chagas cardiomyopathy", "infective urethral stricture", "infection-related hemolytic uremic syndrome", "drug-induced osteoporosis", "pityriasis simplex", "tinea corporis"]
last_modified_at: 2026-11-24
description: "Acetic Acid: predicted new indication post-bacterial disorder (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Acetic Acid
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

## Acetic acid: topical antimicrobial acid → post-bacterial disorder
{: .text-alpha }

## One-Sentence Summary

Acetic acid is a topical antimicrobial acid; in the Pharmac Schedule data compiled for this report it appears in a combination jelly product.
The TxGNN model predicts it may be relevant to **post-bacterial disorder**, but **no clinical trials and no publications** currently support this prediction.
It is a computational prediction only.

<!-- review:begin nz-lic-20261201s-acetic_acid-1 -->

> **Review correction (2026-12-01)**: Originally stated: "Acetic acid is a topical antimicrobial acid, supplied in New Zealand as a combination jelly product." Removed fixed Schedule counts or status (review 2026-12-01): they change with the weekly Pharmac Schedule data. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261201s-acetic_acid-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | post-bacterial disorder |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for acetic acid: "Acetic acid is antibacterial and antifungal; propylene glycol is hydrophilic and provides a low surface tension; benzethonium chloride is a surface active agent that promotes contact of the solution with tissues." ([DailyMed: acetic acid prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c1c28375-9b03-4590-9d39-ab28403da93d), label version 2026-03-18; accessed 2026-11-19.) Acetic acid is known to have antibacterial activity, acting through acidification and disruption of bacterial membranes.

Post-bacterial disorders, however, are generally immune-mediated or post-inflammatory sequelae of a past infection rather than an active infection. A topical antimicrobial acid does not clearly address these processes, so the mechanistic link is weak. The very high TxGNN score reflects a computational association only and should not be read as clinical support.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 536962 | Aci-Jel | Acetic acid with hydroxyquinoline and ricinoleic acid | Jelly with glacial acetic acid 0.94%, hydroxyquin… | No |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The Quick Overview and the table above show the current Pharmac Schedule figures.

<!-- review:begin nz-lic-20261106-acetic_acid-1 -->

> **Review correction (2026-12-01)**: Originally stated: "The one authorization is a multi-ingredient jelly product with an applicator. It is currently valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Updated 2026-12-01: fixed Schedule counts or status removed; the Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-acetic_acid-1 -->

## Safety Considerations

- **Disease-related cautions in the data compiled for this report** (these are not label text): inherited porphyria, porphyrin metabolism disease, porphyria, herpes simplex infection and geniculate herpes zoster.
- **Drug interactions**: no interactions were found in the data queried.

Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score but no supporting trials or publications, and no plausible mechanism linking a topical antimicrobial acid to post-bacterial sequelae. Evidence is at the model-prediction-only level (L5).

**To proceed, the following is needed:**
- Mechanism of action data for acetic acid
- Package insert warnings and contraindications from Medsafe
- A clear clinical definition of "post-bacterial disorder" and a rationale for topical use
- Any preclinical or clinical studies that directly address this condition

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-01 | Removed: "The one authorization is a multi-ingredient jelly product with an applicator" | Corrected (revised 2026-12-01; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: acetic acid prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c1c28375-9b03-4590-9d39-ab28403da93d) |
| 2026-12-01 | "supplied in New Zealand as a combination jelly product" → appears in the Pharmac Schedule data in a combination jelly product | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

