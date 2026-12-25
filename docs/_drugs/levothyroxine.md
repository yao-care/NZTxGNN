---
layout: default
title: Levothyroxine
parent: Model Prediction Only (L5)
nav_order: 272
evidence_level: L5
indication_count: 4
monitor_inn: "LEVOTHYROXINE"
predicted_indications: ["renal hypodysplasia/aplasia", "bilateral renal agenesis", "Potter sequence", "Carney complex"]
last_modified_at: 2026-11-24
description: "Levothyroxine: predicted new indication Renal hypodysplasia/aplasia (evidence level L5). In New Zealand: 9 Pharmac Schedule items"
---

# Levothyroxine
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

## Levothyroxine: Renal hypodysplasia/aplasia
{: .text-alpha }

## One-Sentence Summary

Levothyroxine is a synthetic thyroid hormone, recorded in the knowledge graph for hypothyroidism and other thyroid conditions.
The TxGNN model predicts it may be effective for **renal hypodysplasia/aplasia**,
but there are **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Renal hypodysplasia/aplasia |
| TxGNN Prediction Score | 0.9967 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (9 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 9 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for levothyroxine: "Thyroid hormones exert their physiologic actions through control of DNA transcription and protein synthesis. Triiodothyronine (T3) and L-thyroxine (T4) diffuse into the cell nucleus and bind to thyroid receptor proteins attached to DNA." ([DailyMed: Thyquidity (levothyroxine sodium) prescribing information, Oliva Therapeutics, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0c839877-50e4-455f-9b6c-462efb09cb96), label version 2025-07-03; accessed 2026-11-19.) Levothyroxine is a synthetic thyroid hormone replacement. In the knowledge graph its recorded uses are mainly thyroid-related (hypothyroidism, goitre, thyroid cancer, Hashimoto thyroiditis), plus hyperlipidaemia. These are recorded uses, not approved indications confirmed by local label text.

The link to renal hypodysplasia/aplasia is weak. Thyroid hormone contributes to general fetal development, including the kidney, but this is a speculative connection. Renal hypodysplasia/aplasia is a structural congenital malformation, usually driven by developmental gene defects (for example PAX2, HNF1B, RET). Postnatal levothyroxine is not expected to reverse it. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence, rather than a real therapeutic rationale.

Other top-ranked predictions show the same pattern: bilateral renal agenesis (0.9960), Potter sequence (0.9933) and Carney complex (0.9918). None has supporting trials or literature. Carney complex has only a tenuous indirect link through thyroid involvement.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2307758 | Mercury Pharma | Levothyroxine | Tab 100 mcg | Yes |
| 250295 | Eltroxin | Levothyroxine | Tab 100 mcg | Yes |
| 2534800 | Synthroid | Levothyroxine | Tab 100 mcg | Yes |
| 2534789 | Synthroid | Levothyroxine | Tab 25 mcg | Yes |
| 2307766 | Mercury Pharma | Levothyroxine | Tab 50 mcg | Yes |
| 250287 | Eltroxin | Levothyroxine | Tab 50 mcg | Yes |
| 2534797 | Synthroid | Levothyroxine | Tab 50 mcg | Yes |
| 2676788 | Eltroxin | Levothyroxine | Tablet 100 mcg | Yes |
| 2676761 | Eltroxin | Levothyroxine | Tablet 50 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Others include Eltroxin and Mercury Pharma products in 50 mcg and 100 mcg strengths.

<!-- review:begin nz-lic-20261106-levothyroxine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Showing 5 of 9 valid single-ingredient authorizations. Others include Eltroxin and Mercury Pharma products in 50 mcg and 100 mcg strengths." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-levothyroxine-1 -->

<!-- review:begin nz-lsmpc-20261225-levothyroxine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Eltroxin, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Levothyroxine is indicated for the treatment of hypothyroidism.

Source: [Eltroxin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EltroxintabNEW.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 250287; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-levothyroxine-1 -->

## Safety Considerations

- **Contraindication relations in the knowledge graph** (not label text): hypertension, pituitary hormone deficiencies and hypopituitarism, hypogonadotropic hypogonadism (including Kallmann syndrome), osteoporosis (including postmenopausal), diabetes mellitus and diabetic ketoacidosis, coronary artery disease, myocardial infarction, and thymus gland disease.
- **Drug Interactions** (100 recorded; examples of moderate-level interactions): antidiabetic drugs (metformin, acarbose, pioglitazone, alogliptin, canagliflozin, dapagliflozin, empagliflozin, dulaglutide, albiglutide, chlorpropamide), proton pump inhibitors (omeprazole, rabeprazole, dexlansoprazole), calcium and magnesium salts (calcium acetate, calcium phosphate, magnesium oxide), and sympathomimetics (epinephrine, isometheptene, diethylpropion). Cimetidine is a minor interaction.

Please refer to the package insert for warnings and label contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting trials or publications, and no study directly addresses renal hypodysplasia/aplasia, so the evidence level is L5. The condition is a structural congenital malformation with no plausible pharmacological rationale for levothyroxine.

**To proceed, the following is needed:**
- Mechanism of action data and a credible biological rationale linking thyroid hormone to renal development defects
- Any preclinical or clinical studies directly examining levothyroxine in this disease
- Package insert warnings and contraindications from Medsafe for a safety review
- Review of the TxGNN model (deep learning) output, whose scores may reflect similarities the model learned between related diseases rather than biological evidence, and consideration of higher-plausibility predictions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Showing 5 of 9 valid single-ingredient authorizations" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Thyquidity (levothyroxine sodium) prescribing information, Oliva Therapeutics, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0c839877-50e4-455f-9b6c-462efb09cb96) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Eltroxin added as a quotation | Added a sourced section | [Eltroxin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EltroxintabNEW.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

