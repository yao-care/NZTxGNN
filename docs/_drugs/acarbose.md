---
layout: default
title: Acarbose
parent: Model Prediction Only (L5)
nav_order: 13
evidence_level: L5
indication_count: 9
monitor_inn: "ACARBOSE"
predicted_indications: ["classic stiff person syndrome", "focal stiff limb syndrome", "thiamine-responsive dysfunction syndrome", "opsismodysplasia", "drug-induced localized lipodystrophy", "centrifugal lipodystrophy", "pressure-induced localized lipoatrophy", "idiopathic localized lipodystrophy", "pancreatic agenesis"]
last_modified_at: 2026-11-19
description: "Acarbose: predicted new indication Classic stiff person syndrome (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Acarbose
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

## Acarbose: alpha-glucosidase inhibitor → classic stiff person syndrome
{: .text-alpha }

## One-Sentence Summary

Acarbose is an intestinal alpha-glucosidase inhibitor that slows carbohydrate digestion and is used to lower blood sugar after meals.
The TxGNN model predicts it may be relevant to **classic stiff person syndrome**, with a score of 0.9965.
There are **no clinical trials and no publications** on this disease, so the prediction rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Classic stiff person syndrome |
| TxGNN Prediction Score | 0.9965 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for acarbose: "In contrast to sulfonylureas, Acarbose Tablets do not enhance insulin secretion. The antihyperglycemic action of acarbose results from a competitive, reversible inhibition of pancreatic alpha-amylase and membrane-bound intestinal alpha-glucoside hydrolase enzymes." ([DailyMed: acarbose prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1ba7a072-03b0-41f2-be7a-101145bdef3a), label version 2026-08-11; accessed 2026-11-19.) Acarbose is generally understood to act locally in the gut, inhibiting alpha-glucosidase enzymes and so reducing the absorption of carbohydrates after meals.

Stiff person syndrome is a rare autoimmune neurological disorder, typically linked to anti-GAD antibodies, that causes muscle stiffness and spasms. Nothing connects the action of acarbose to this autoimmune mechanism. The high score most likely reflects associations between diabetes and GAD autoimmunity in the model's training data rather than a therapeutic rationale. The same score appears for focal stiff limb syndrome, a related variant, which suggests the result comes from shared model associations rather than separate evidence. The prediction is therefore not mechanistically supported at this time.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for classic stiff person syndrome. Publications retrieved for other predictions in the model output concern diabetes in general and do not address this disease.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2402416 | Accarb | Acarbose | Tab 100 mg | Yes |
| 2402408 | Accarb | Acarbose | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-acarbose-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for acarbose. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In a study of 6 healthy men, less than 2% of an oral dose of acarbose was absorbed as active drug, while approximately 35% of total radioactivity from a 14 C-labeled oral dose was absorbed. An average of 51% of an oral dose was excreted in the feces as unabsorbed drug-related radioactivity within 96 hours of ingestion." |
| Metabolism | "Acarbose is metabolized exclusively within the gastrointestinal tract, principally by intestinal bacteria, but also by digestive enzymes. A fraction of these metabolites (approximately 34% of the dose) was absorbed and subsequently excreted in the urine." |
| Excretion | "The fraction of acarbose that is absorbed as intact drug is almost completely excreted by the kidneys. When acarbose was given intravenously, 89% of the dose was recovered in the urine as active drug within 48 hours." |

Source: [DailyMed: acarbose prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1ba7a072-03b0-41f2-be7a-101145bdef3a), label version 2026-08-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-acarbose-1 -->

<!-- review:begin nz-lsmpc-20261225-acarbose-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Accarb, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Acarbose is indicated for the additional treatment of insulin dependent and non-insulin dependent diabetes mellitus in association with diet.

Source: [Accarb — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/accarbtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2402408; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-acarbose-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction query returned 100 records. Examples at moderate level include acetazolamide, salbutamol, aloe vera leaf, alpelisib, amprenavir, aripiprazole, asenapine, atazanavir, bedaquiline, bendroflumethiazide and betamethasone. Minor-level examples include albiglutide, alclometasone (topical), lipoic acid and amcinonide.

Please refer to the package insert for warnings and contraindications, which are not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting trials or publications, and no plausible mechanistic link between acarbose and stiff person syndrome was identified. The evidence level is L5 (model prediction only).

**To proceed, the following is needed:**
- A plausible mechanistic hypothesis connecting alpha-glucosidase inhibition to the disease
- Any preclinical or clinical studies that directly address stiff person syndrome
- Detailed mechanism-of-action data for acarbose
- Package insert warnings and contraindications from Medsafe

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: acarbose prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1ba7a072-03b0-41f2-be7a-101145bdef3a) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: acarbose prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1ba7a072-03b0-41f2-be7a-101145bdef3a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Accarb added as a quotation | Added a sourced section | [Accarb — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/accarbtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

