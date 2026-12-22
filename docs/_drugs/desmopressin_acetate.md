---
layout: default
title: Desmopressin Acetate
parent: Model Prediction Only (L5)
nav_order: 161
evidence_level: L5
indication_count: 6
drugbank_id: DB00035
monitor_inn: "Desmopressin"
predicted_indications: ["congenital prothrombin deficiency", "inherited thrombophilia", "Glanzmann thrombasthenia", "primary release disorder of platelets", "Scott syndrome", "flood factor deficiency"]
last_modified_at: 2026-12-23
description: "Desmopressin Acetate: predicted new indication Congenital prothrombin deficiency (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Desmopressin Acetate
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

## Desmopressin Acetate: Congenital prothrombin deficiency
{: .text-alpha }

## One-Sentence Summary

Desmopressin acetate is a synthetic analogue of the hormone vasopressin and is currently marketed in New Zealand in several forms (tablet, wafer, nasal spray and injection).
The TxGNN model predicts it may be useful for **congenital prothrombin deficiency**, with a score of **0.9970**.
No clinical trials or publications were found for this disease, so the evidence rests on the model prediction alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Congenital prothrombin deficiency |
| TxGNN Prediction Score | 0.9970 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for desmopressin acetate: "Desmopressin acetate increases plasma levels of factor VIII activity in patients with hemophilia and von Willebrand's disease Type I. The antidiuretic effects of desmopressin acetate are mediated by stimulation of vasopressin 2 (V2) receptors, thereby increasing water re-absorption in the kidney, and hence reducing urine production. Desmopressin acetate is a replacement hormone for antidiuretic hormone in the treatment of central diabetes insipidus." ([DailyMed: Ddavp (desmopressin acetate) prescribing information, Ferring Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=651f6fee-a2c7-431b-8d5d-58b156c72244), label version 2022-09-28; accessed 2026-12-22.) As a vasopressin analogue, it is generally understood to act on V2 receptors. This triggers the release of von Willebrand factor (VWF) and factor VIII from endothelial stores, which raises their plasma levels.

This pathway does not obviously apply to congenital prothrombin deficiency. Prothrombin (factor II) is not known to be released by this mechanism, and no plausible mechanistic link has been established. The high TxGNN score is a computational prediction only. It should not be read as evidence of benefit, and it has not been backed by any trial or publication.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2603268 | Minirin Melt | Desmopressin | Wafer 120 mcg | Yes |
| 338192 | Minirin | Desmopressin acetate | Inj 4 mcg per ml, 1 ml | Yes |
| 2702916 | Desmopressin-PH&T | Desmopressin acetate | Nasal spray 10 mcg per dose, 6 ml | Yes |
| 492620 | Minirin | Desmopressin acetate | Tab 100 mcg | Yes |
| 492639 | Minirin | Desmopressin acetate | Tab 200 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No trials or publications address this disease. The proposed mechanism (release of VWF and factor VIII) does not match the underlying defect, which is a prothrombin deficiency. The prediction therefore remains at evidence level L5.

**To proceed, the following is needed:**
- Mechanism of action data for desmopressin, to test whether any plausible link to prothrombin deficiency exists
- Direct clinical or laboratory evidence of desmopressin effect in patients with prothrombin deficiency
- The Medsafe package insert warnings and contraindications, to complete the safety screening
- Confirmation that the disease mapping in the source data is correct before any further assessment

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism of action data for desmopressin is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ddavp (desmopressin acetate) prescribing information, Ferring Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=651f6fee-a2c7-431b-8d5d-58b156c72244) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

