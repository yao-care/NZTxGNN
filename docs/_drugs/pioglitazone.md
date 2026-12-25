---
layout: default
title: Pioglitazone
parent: Model Prediction Only (L5)
nav_order: 368
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "PIOGLITAZONE"
predicted_indications: ["opsismodysplasia", "focal stiff limb syndrome", "classic stiff person syndrome", "thiamine-responsive dysfunction syndrome", "drug-induced localized lipodystrophy", "centrifugal lipodystrophy", "pressure-induced localized lipoatrophy", "idiopathic localized lipodystrophy", "pancreatic agenesis"]
description: "Pioglitazone: predicted new indication Opsismodysplasia (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Pioglitazone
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

## Pioglitazone: Opsismodysplasia
{: .text-alpha }

## One-Sentence Summary

Pioglitazone is a PPAR-gamma agonist insulin sensitizer, originally used to treat type 2 diabetes mellitus.
The TxGNN model predicts it may be effective for **Opsismodysplasia**, a rare skeletal dysplasia,
but there are **0 clinical trials** and **0 publications** supporting this prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Opsismodysplasia |
| TxGNN Prediction Score | 0.9959 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pioglitazone: "ACTOS is a thiazolidinedione that depends on the presence of insulin for its mechanism of action. ACTOS decreases insulin resistance in the periphery and in the liver resulting in increased insulin-dependent glucose disposal and decreased hepatic glucose output. […] Pioglitazone is not an insulin secretagogue." ([DailyMed: Actos (pioglitazone) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d2ddc491-88a9-4063-9150-443b4fa4330c), label version 2025-03-28; accessed 2026-11-19.) Based on known pharmacology, pioglitazone is a PPAR-gamma agonist (thiazolidinedione class). It improves insulin sensitivity, and its efficacy in type 2 diabetes is well established.

Opsismodysplasia is a rare skeletal dysplasia caused by mutations in INPPL1 (SHIP2), a gene that modulates PI3K/AKT signalling. Pioglitazone acts on insulin-related pathways, so a loose link through insulin/PI3K signalling is conceivable. However, no direct mechanistic or clinical evidence supports this connection. The high TxGNN score is a model prediction only.

Other top-ranked predictions are also unsupported by trials or publications. They include focal stiff limb syndrome, classic stiff person syndrome, thiamine-responsive dysfunction syndrome, and several localized lipodystrophies. The lipodystrophy predictions have a more plausible mechanism, since PPAR-gamma drives adipocyte differentiation, but there are still no data. Pancreatic agenesis is the only prediction with retrieved literature. That literature consists of general type 2 diabetes and thiazolidinedione reviews that do not address the condition, and the mechanism is unsuitable because pioglitazone needs residual insulin or beta-cell function to work.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for opsismodysplasia.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2479435 | Vexazone | Pioglitazone | Tab 15 mg | Yes |
| 2739917 | Rising | Pioglitazone | Tab 15 mg | Yes |
| 2479443 | Vexazone | Pioglitazone | Tab 30 mg | Yes |
| 2739925 | Rising | Pioglitazone | Tab 30 mg | Yes |
| 2479451 | Vexazone | Pioglitazone | Tab 45 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-pioglitazone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pioglitazone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following oral administration of pioglitazone, T max of pioglitazone was within two hours. Food delays the T max to three to four hours but does not alter the extent of absorption (AUC)." |
| Distribution | "The mean apparent volume of distribution (Vd/F) of pioglitazone following single-dose administration is 0.63 ± 0.41 (mean ± SD) L/kg of body weight. Pioglitazone is extensively protein bound (> 99%) in human serum, principally to serum albumin." |
| Metabolism | "Pioglitazone is extensively metabolized by hydroxylation and oxidation; the metabolites also partly convert to glucuronide or sulfate conjugates. Metabolites M-III and M-IV are the major circulating active metabolites in humans." |

Source: [DailyMed: pioglitazone prescribing information, NuCare Pharmaceuticals,Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a4751cb4-0700-dd22-e053-2995a90adfdb), label version 2024-07-17; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pioglitazone-1 -->

<!-- review:begin nz-lsmpc-20261225-pioglitazone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vexazone, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Vexazone is indicated for the treatment of type 2 diabetes mellitus inadequately controlled by diet.
> Vexazone is effective as a single agent and may also be used in combination with sulfonylureas, metformin or insulin when diet plus the single agent does not result in adequate glycaemic control.

Source: [Vexazone — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vexazonetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2479435; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pioglitazone-1 -->

## Safety Considerations

- **Contraindications (from knowledge graph, not label text)**: kidney disease, liver disease, gallbladder disease, congestive heart failure, adrenocortical insufficiency / Addison disease, thymus gland disease, infectious disease, pyoureter, and multiple pituitary hormone deficiency and hypogonadotropic hypogonadism-related conditions (including Kallmann syndrome and Sheehan syndrome).
- **Drug Interactions**: 100 interactions were identified. Those shown are mostly Moderate (some Minor). Main ones include:
  - Moderate: abiraterone, abametapir (topical), phenylephrine, pseudoephedrine, epinephrine, salbutamol, formoterol, acetazolamide, hydrocortisone, hydrochlorothiazide, alpelisib, ethanol, aloe vera leaf
  - Minor: nifedipine, ethinylestradiol, lipoic acid, topical corticosteroids (hydrocortisone, alclometasone, amcinonide), aminoglutethimide

Package insert warnings and contraindications were not available. Please refer to the package insert for the full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting clinical trials or publications (evidence level L5), the mechanistic link to opsismodysplasia is speculative.

<!-- review:begin nz-lic-20261106-pioglitazone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The prediction has no supporting clinical trials or publications (evidence level L5), the mechanistic link to opsismodysplasia is speculative, and pioglitazone is marketed in New Zealand with 3 valid licences of 3." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pioglitazone-2 -->

**To proceed, the following is needed:**
- Mechanistic evidence linking PPAR-gamma or insulin/PI3K signalling to INPPL1-related skeletal dysplasia (preclinical or in vitro studies)
- Detailed mechanism of action data
- Package insert warnings and contraindications for a formal safety screen
- Review of the knowledge-graph contraindications (heart failure, liver and kidney disease) against the likely paediatric target population

<!-- review:begin nz-lic-20261106-pioglitazone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Review of the knowledge-graph contraindications (heart failure, liver and kidney disease) against the likely paediatric target population / Clarification of the regulatory pathway given the cancelled New Zealand licences" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pioglitazone-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of the regulatory pathway given the cancelled New Zealand licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and pioglitazone is marketed in New Zealand with 3 valid licences of 3" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Actos (pioglitazone) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d2ddc491-88a9-4063-9150-443b4fa4330c) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: pioglitazone prescribing information, NuCare Pharmaceuticals,Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a4751cb4-0700-dd22-e053-2995a90adfdb) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vexazone added as a quotation | Added a sourced section | [Vexazone — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vexazonetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

