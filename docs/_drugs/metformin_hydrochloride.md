---
layout: default
title: Metformin Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 333
evidence_level: L5
indication_count: 5
drugbank_id: DB00331
monitor_inn: "Metformin"
predicted_indications: ["focal stiff limb syndrome", "classic stiff person syndrome", "opsismodysplasia", "thiamine-responsive dysfunction syndrome", "drug-induced localized lipodystrophy"]
last_modified_at: 2026-12-22
description: "Metformin Hydrochloride: predicted new indication Focal stiff limb syndrome (evidence level L5). In New Zealand: 8 Pharmac Schedule items"
---

# Metformin Hydrochloride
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

## Metformin Hydrochloride: Focal stiff limb syndrome
{: .text-alpha }

## One-Sentence Summary

Metformin hydrochloride is a biguanide-class medicine marketed in New Zealand.
The TxGNN model predicts it may be effective for **focal stiff limb syndrome**, with a prediction score of 0.9945.
However, **no clinical trials and no publications** were found for this prediction, so it rests on the model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Focal stiff limb syndrome |
| TxGNN Prediction Score | 0.9945 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (8 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 8 |
| Number of Authorizations | 8 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metformin hydrochloride: "Metformin is an antihyperglycemic agent which improves glucose tolerance in patients with type 2 diabetes mellitus, lowering both basal and postprandial plasma glucose. Metformin decreases hepatic glucose production, decreases intestinal absorption of glucose, and improves insulin sensitivity by increasing peripheral glucose uptake and utilization." ([DailyMed: Metformin Hydrochloride Extended Release (metformin hydrochloride) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=14f3091c-f243-4364-b433-727c7d4ef8d5), label version 2026-07-07; accessed 2026-12-21.) Metformin is generally known to activate AMPK and to improve insulin sensitivity, and it has anti-inflammatory effects. These are general pharmacological properties and are not established for this condition.

Focal stiff limb syndrome is a rare variant within the stiff person spectrum. It is thought to involve autoimmune or GABAergic dysfunction, often with anti-GAD65 antibodies. Any link to metformin is speculative. Stiff person spectrum disorders often co-occur with diabetes, which may partly explain why the model associates this condition with antidiabetic drugs. That association does not show that metformin treats the neurological disease.

No mechanistic link is supported by the data compiled for this report. The high score (0.9945) is the only support.

Other predictions in the data (classic stiff person syndrome, opsismodysplasia, thiamine-responsive dysfunction syndrome, drug-induced localized lipodystrophy) are also supported only by model scores and have no trials or literature. They are not the focus of this report.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2628031 | Metformin Viatris | Metformin hydrochloride | Tab immediate-release 500 mg | Yes |
| 2628058 | Metformin Viatris | Metformin hydrochloride | Tab immediate-release 850 mg | Yes |
| 2599740 | Jardiamet | Empagliflozin with metformin hydrochloride | Tab 12.5 mg with 1,000 mg metformin hydrochloride | Yes |
| 2599732 | Jardiamet | Empagliflozin with metformin hydrochloride | Tab 12.5 mg with 500 mg metformin hydrochloride | Yes |
| 2599724 | Jardiamet | Empagliflozin with metformin hydrochloride | Tab 5 mg with 1,000 mg metformin hydrochloride | Yes |
| 2599716 | Jardiamet | Empagliflozin with metformin hydrochloride | Tab 5 mg with 500 mg metformin hydrochloride | Yes |
| 2554828 | Galvumet | Vildagliptin with metformin hydrochloride | Tab 50 mg with 1,000 mg metformin hydrochloride | Yes |
| 2554801 | Galvumet | Vildagliptin with metformin hydrochloride | Tab 50 mg with 850 mg metformin hydrochloride | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting clinical trials or publications, and no mechanistic link is supported by the available data. The evidence level is L5 (model prediction only).

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications, which are required before any safety screening
- Mechanism of action data for metformin
- A literature and trial search that directly addresses focal stiff limb syndrome
- Preclinical or mechanistic evidence linking metformin to GABAergic or autoimmune pathways in stiff person spectrum disorders

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Metformin Hydrochloride Extended Release (metformin hydrochloride) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=14f3091c-f243-4364-b433-727c7d4ef8d5) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

