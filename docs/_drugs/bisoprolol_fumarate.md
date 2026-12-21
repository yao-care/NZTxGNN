---
layout: default
title: Bisoprolol Fumarate
parent: Model Prediction Only (L5)
nav_order: 77
evidence_level: L5
indication_count: 4
drugbank_id: DB00612
monitor_inn: "Bisoprolol"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome"]
last_modified_at: 2026-12-22
description: "Bisoprolol Fumarate: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Bisoprolol Fumarate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Bisoprolol Fumarate: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Bisoprolol fumarate is a beta-1 selective adrenergic blocker that is currently marketed in New Zealand as single-ingredient tablets.
The TxGNN model predicts it may be effective for **malignant hypertensive renal disease**.
However, **no clinical trials and no publications** directly support this prediction, so it remains a computational prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Authorizations | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for bisoprolol fumarate: "BISOPROLOL FUMARATE is a beta 1 -selective (cardioselective) adrenoceptor blocking agent without significant membrane stabilizing activity or intrinsic sympathomimetic activity in its therapeutic dosage range. Cardioselectivity is not absolute, however, and at higher doses (≥ 20 mg) bisoprolol fumarate also inhibits beta 2 -adrenoceptors, chiefly located in the bronchial and vascular musculature; to retain selectivity it is therefore important to use the lowest effective dose." ([DailyMed: bisoprolol fumarate prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6517d564-ea55-4084-a8ab-34fea548c24e), label version 2026-11-11; accessed 2026-12-21.) Bisoprolol belongs to the class of beta-1 selective adrenergic antagonists. This class lowers blood pressure and reduces renin release from the juxtaglomerular cells of the kidney.

Because blood pressure control and the renin system are central to hypertensive kidney damage, there is a biologically plausible link to malignant hypertensive renal disease. This link is a hypothesis only.

There are important caveats. No trials or publications were found for this indication, so the high score (0.9994) is a computational output without clinical support. Beta-blockers are also not first-line therapy for malignant hypertension or hypertensive nephropathy, where RAAS inhibitors and parenteral agents are generally preferred.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2660377 | Ipca-Bisoprolol | Bisoprolol fumarate | Tab 10 mg | Yes |
| 2660350 | Ipca-Bisoprolol | Bisoprolol fumarate | Tab 2.5 mg | Yes |
| 2660369 | Ipca-Bisoprolol | Bisoprolol fumarate | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score but no clinical trials or publications addressing malignant hypertensive renal disease. The evidence level is L5, and current treatment practice favours other drug classes for this condition.

**To proceed, the following is needed:**
- Mechanism of action data and a mechanistic analysis specific to malignant hypertensive renal disease
- Package insert warnings and contraindications from Medsafe, to enable safety screening
- Preclinical or clinical studies that directly examine bisoprolol in hypertensive kidney disease
- A comparison against current standard therapy (RAAS inhibitors and parenteral agents) to define any potential role

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: bisoprolol fumarate prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6517d564-ea55-4084-a8ab-34fea548c24e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

