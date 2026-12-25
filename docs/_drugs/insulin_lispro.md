---
layout: default
title: Insulin Lispro
parent: Model Prediction Only (L5)
nav_order: 239
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "INSULIN LISPRO"
predicted_indications: ["autoimmune oophoritis", "thiamine-responsive dysfunction syndrome", "focal stiff limb syndrome", "classic stiff person syndrome", "opsismodysplasia", "drug-induced localized lipodystrophy", "pancreatic agenesis", "centrifugal lipodystrophy", "pressure-induced localized lipoatrophy"]
description: "Insulin Lispro: predicted new indication Autoimmune oophoritis (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Insulin Lispro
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

## Insulin Lispro: Autoimmune oophoritis
{: .text-alpha }

## One-Sentence Summary

Insulin lispro is a rapid-acting insulin analogue, originally used to control blood glucose in type 1 and type 2 diabetes mellitus and to treat diabetic ketoacidosis.
The TxGNN model predicts it may be effective for **autoimmune oophoritis**, but **no clinical trials and no publications** support this prediction.
It is a computational signal only and should be treated as hypothesis-generating.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Autoimmune oophoritis |
| TxGNN Prediction Score | 0.9978 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for insulin lispro: "Regulation of glucose metabolism is the primary activity of insulins and insulin analogs, including insulin lispro products. Insulins lower blood glucose by stimulating peripheral glucose uptake by skeletal muscle and fat, and by inhibiting hepatic glucose production." ([DailyMed: Admelog (insulin lispro) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=12ec9e3f-e2ac-43a1-b334-8b6538cf2bb0), label version 2026-09-03; accessed 2026-11-19.) Based on known information, insulin lispro is a rapid-acting insulin analogue whose efficacy in diabetes is well established. It replaces or supplements endogenous insulin to lower blood glucose.

The only plausible link to autoimmune oophoritis is indirect. Autoimmune polyendocrine syndromes can occur together with insulin-dependent autoimmune diabetes. This is a co-occurrence of diseases, not a treatment rationale. Insulin would not be expected to modify ovarian autoimmunity.

The very high score (0.9978) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence, rather than genuine therapeutic potential. Other top predictions show similar patterns (shared diabetic phenotype, shared anti-GAD autoimmunity, or insulin-injection adverse effects).

## Other Predicted Indications Reviewed

| Rank | Predicted Indication | Score | Evidence Level | Assessment |
|------|------|------|------|------|
| 2 | Thiamine-responsive dysfunction syndrome | 0.9937 | L5 | Insulin would only manage the diabetes component, not the underlying transporter defect |
| 3 | Focal stiff limb syndrome | 0.9936 | L5 | Link is shared anti-GAD autoimmunity; no therapeutic rationale |
| 4 | Classic stiff person syndrome | 0.9936 | L5 | Insulin would only treat comorbid diabetes |
| 5 | Opsismodysplasia | 0.9934 | L5 | Pathway-level link (INPPL1/SHIP2) only; hypothesis |
| 6 | Drug-induced localized lipodystrophy | 0.9909 | L5 | Insulin is more likely a cause than a treatment (safety signal) |
| 7 | Pancreatic agenesis | 0.9909 | L5 | Insulin replacement is rational but overlaps with existing diabetes use; evidence indirect |
| 8 | Centrifugal lipodystrophy | 0.9904 | L5 | No rationale for benefit |
| 9 | Pressure-induced localized lipoatrophy | 0.9903 | L5 | Likely adverse-effect association; insulin may contribute |

Pancreatic agenesis is the only prediction with a mechanistically sound rationale, but it is essentially standard insulin replacement rather than true repurposing.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

For the top-ranked prediction (autoimmune oophoritis), currently no related literature is available.

The only publication found across the predictions relates to pancreatic agenesis (rank 7):

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12150359](https://pubmed.ncbi.nlm.nih.gov/12150359/) | 2002 | Review | Journal of the American Pharmaceutical Association | General review of insulin therapy in type 2 diabetes and how to start it; not specific to pancreatic agenesis |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2702983 | Humalog | Insulin lispro | Inj 100 u per ml, 10 ml vial | Yes |
| 490865 | Humalog | Insulin lispro | Inj 100 u per ml, 3 ml | Yes |
| 2011050 | Humalog Mix 25 | Insulin lispro with insulin lispro protamine | Inj lispro 25% with insulin lispro protamine 75%… | Yes |
| 2235854 | Humalog Mix 50 | Insulin lispro with insulin lispro protamine | Inj lispro 50% with insulin lispro protamine 50%… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-insulin_lispro-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for insulin lispro. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Absorption and Bioavailability — Studies in healthy volunteers and patients with diabetes demonstrated that HUMALOG is absorbed more quickly than regular human insulin. In healthy volunteers given subcutaneous doses of HUMALOG ranging from 0.1 to 0.4 unit/kg, peak serum levels were seen 30 to 90 minutes after dosing. When healthy volunteers received equivalent doses of regular human insulin, peak insulin levels occurred between 50 to 120 minutes after dosing. Similar results were seen in patients with type 1 diabetes ( see Figure 2 )." |

Source: [DailyMed: Humalog (insulin lispro) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c6b8ff07-d3e2-457f-8a38-b60de60adf75), label version 2025-04-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-insulin_lispro-1 -->

<!-- review:begin nz-lsmpc-20261225-insulin_lispro-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Humalog, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> For the treatment of patients with Type 1 (IDDM) and Type 2 (NIDDM) diabetes mellitus who require insulin for the maintenance of normal glucose homeostasis.

Source: [Humalog — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/Humaloginj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2702983; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-insulin_lispro-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screen returned 100 interacting drugs in total. The list reviewed here mostly shows moderate-level interactions, with a few minor ones. Examples include:
  - Sympathomimetics and beta-agonists: phenylephrine, pseudoephedrine, epinephrine, salbutamol, formoterol
  - Beta-blocker: acebutolol
  - Other glucose-lowering agents: metformin, alogliptin, albiglutide
  - Corticosteroids: hydrocortisone (moderate); topical hydrocortisone and alclometasone (minor)
  - Hormonal agents: estradiol, ethinylestradiol, levonorgestrel
  - Others: acetazolamide, hydrochlorothiazide, doxycycline, ethanol, alpelisib
- **Injection-site effects**: Localized lipodystrophy (lipohypertrophy and lipoatrophy) is a recognized effect of injected insulin. It relates directly to predictions ranked 6 and 9.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction, autoimmune oophoritis, rests only on a computational score, with no trials or literature and no plausible mechanism by which insulin lispro would treat it. Several other predictions reflect adverse-effect associations or comorbid diabetes rather than genuine repurposing potential.

**To proceed, the following is needed:**
- Mechanism of action data for insulin lispro
- Package insert warnings and contraindications (not available in the data compiled for this report)
- Any clinical or preclinical evidence linking insulin to ovarian autoimmunity
- If pursued at all, a focused review of pancreatic agenesis, where insulin replacement is already standard care, rather than the high-scoring but unsupported predictions

<!-- review:begin nz-lic-20261106-insulin_lispro-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Any clinical or preclinical evidence linking insulin to ovarian autoimmunity / Clarification of current New Zealand licensing, since both Humalog licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-insulin_lispro-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of current New Zealand licensing, since both Humalog licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Admelog (insulin lispro) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=12ec9e3f-e2ac-43a1-b334-8b6538cf2bb0) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Humalog (insulin lispro) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c6b8ff07-d3e2-457f-8a38-b60de60adf75) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Humalog added as a quotation | Added a sourced section | [Humalog — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/Humaloginj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

