---
layout: default
title: Amiloride
parent: Model Prediction Only (L5)
nav_order: 32
drugbank_id: DB00594
evidence_level: L5
indication_count: 5
monitor_inn: "Amiloride"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "chronic pulmonary heart disease"]
last_modified_at: 2026-11-24
description: "Amiloride: predicted new indication malignant hypertensive renal disease (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Amiloride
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

## Amiloride: potassium-sparing diuretic (ENaC blocker) → malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Amiloride is a potassium-sparing diuretic that blocks epithelial sodium channels (ENaC). The TxGNN model predicts it may be useful for **malignant hypertensive renal disease**. This prediction rests on the model alone: the data compiled for this report contain **no clinical trials and no publications** on this disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9982 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for amiloride: "Amiloride HCl is a potassium-conserving (antikaliuretic) drug that possesses weak (compared with thiazide diuretics) natriuretic, diuretic, and antihypertensive activity. These effects have been partially additive to the effects of thiazide diuretics in some clinical studies." ([DailyMed: amiloride hydrochloride prescribing information, Kesin Pharma Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5eedadbd-9be9-b920-e063-6394a90afa68), label version 2026-11-11; accessed 2026-11-19.) The pharmacology records do show that amiloride blocks ENaC. It also acts on acid-sensing ion channels (ASIC1–3) and sodium/hydrogen exchangers. Blocking ENaC reduces renal sodium reabsorption, which lowers blood pressure.

Malignant hypertensive renal disease is kidney injury caused by severely elevated blood pressure. The prediction is plausible only through amiloride's general blood-pressure-lowering and ENaC-blocking activity. No data link amiloride to this specific condition.

Caution is needed. In this setting, rapid blood pressure control and kidney protection are the priorities. A potassium-sparing diuretic carries a risk of high blood potassium (hyperkalaemia) when kidney function is impaired. This prediction is a model output only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 344710 | Biomed | Amiloride hydrochloride | Oral liq 1 mg per ml | Yes |
| 2643022 | Wockhardt | Amiloride hydrochloride | Tab 5 mg | Yes |
| 2663120 | Padagis | Amiloride hydrochloride | Tab 5 mg | Yes |
| 2125536 | Frumil | Amiloride hydrochloride with furosemide | Tab 5 mg with furosemide 40 mg | Yes |
| 2364433 | Moduretic | Amiloride hydrochloride with hydrochlorothiazide | Tab 5 mg with hydrochlorothiazide 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The available forms are 5 mg tablets and a 1 mg/mL oral liquid.

<!-- review:begin nz-lic-20261106-amiloride-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Amiloride is marketed in New Zealand, with 3 valid licences. The available forms are 5 mg tablets and a 1 mg/mL oral liquid. The licence records carry no indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-amiloride-1 -->

## Safety Considerations

Please refer to the package insert for safety information. Package insert warnings and contraindications were not available for this report, so safety screening cannot yet be completed. Hyperkalaemia in patients with impaired kidney function is the key theoretical concern for this indication.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN score (0.9982). No trials or publications address malignant hypertensive renal disease, and potassium retention is a concern in kidney impairment.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (Medsafe), to complete safety screening
- Detailed mechanism of action data
- A literature and trial search specific to amiloride in malignant hypertension and hypertensive kidney injury
- A hyperkalaemia and renal function risk assessment for this population

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Amiloride is marketed in New Zealand, with 3 valid licences. The licence records carry no indication text" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data for amiloride is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: amiloride hydrochloride prescribing information, Kesin Pharma Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5eedadbd-9be9-b920-e063-6394a90afa68) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

