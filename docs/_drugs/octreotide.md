---
layout: default
title: Octreotide
parent: Model Prediction Only (L5)
nav_order: 333
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
monitor_inn: "OCTREOTIDE"
predicted_indications: ["vulvar inverted follicular keratosis", "seborrheic keratosis"]
description: "Octreotide: predicted new indication Vulvar inverted follicular keratosis (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Octreotide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Octreotide: Vulvar inverted follicular keratosis
{: .text-alpha }

## One-Sentence Summary

Octreotide is a somatostatin analogue, originally used to treat acromegaly, hyperpituitarism and carcinoid syndrome.
The TxGNN model predicts it may be effective for **vulvar inverted follicular keratosis**, but there are **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Vulvar inverted follicular keratosis |
| TxGNN Prediction Score | 0.9958 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for octreotide: "Sandostatin Injection exerts pharmacologic actions similar to the natural hormone, somatostatin. It is an even more potent inhibitor of GH, glucagon, and insulin than somatostatin. […] By virtue of these pharmacological actions, octreotide has been used to treat the symptoms associated with metastatic carcinoid tumors (flushing and diarrhea), and VIP secreting adenomas (watery diarrhea)." ([DailyMed: Sandostatin (octreotide acetate) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4e2c9856-1836-49f0-9472-4dbeeb408f39), label version 2026-07-22; accessed 2026-11-19.) Based on known information, octreotide is a somatostatin analogue that acts mainly on somatostatin receptors (SSTR2 and SSTR5). Its efficacy in acromegaly and carcinoid syndrome is established, which is consistent with suppressing hormone secretion and cell growth signalling.

A link to vulvar inverted follicular keratosis, a benign follicular keratinocyte lesion, is speculative. It would depend on somatostatin receptor expression in skin or follicular epithelium and on antiproliferative or anti-IGF-1 effects. Neither is supported by the data compiled for this report. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

A second predicted indication, **seborrheic keratosis** (score 0.9955), has the same problem. It also has no trials or literature, and it is a common benign lesion with low-risk standard treatments such as cryotherapy and curettage. A systemic peptide drug would have an unfavourable risk-benefit balance without supporting evidence. The two scores are nearly identical. Both come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not independent biological evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

No approved indication text is recorded.

<!-- review:begin nz-lic-20261106-octreotide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 11 licences are valid, and no approved indication text is recorded. The table lists 5 of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-octreotide-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2595885 | Octreotide GH | Octreotide | Inj 100 mcg per ml, 1 ml ampoule | Yes |
| 2629518 | Max Health | Octreotide | Inj 100 mcg per ml, 1 ml ampoule | Yes |
| 2669382 | Sun Pharma | Octreotide | Inj 100 mcg per ml, 1 ml ampoule | Yes |
| 2687275 | Omega | Octreotide | Inj 100 mcg per ml, 1 ml vial | Yes |
| 2595907 | Octreotide GH | Octreotide | Inj 50 mcg per ml, 1 ml ampoule | Yes |
| 2629534 | Max Health | Octreotide | Inj 50 mcg per ml, 1 ml ampoule | Yes |
| 2695375 | Omega | Octreotide | Inj 50 mcg per ml, 1 ml vial | Yes |
| 2595893 | Octreotide GH | Octreotide | Inj 500 mcg per ml, 1 ml ampoule | Yes |
| 2629526 | Max Health | Octreotide | Inj 500 mcg per ml, 1 ml ampoule | Yes |
| 2669390 | Sun Pharma | Octreotide | Inj 500 mcg per ml, 1 ml ampoule | Yes |
| 2694433 | Omega | Octreotide | Inj 500 mcg per ml, 1 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-octreotide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for octreotide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In healthy subjects, similar systemic exposure (AUC) was observed between a single dose oral administration of MYCAPSSA (20 mg octreotide acetate), and a single dose of subcutaneous Sandostatin IR (0.1 mg octreotide acetate). Peak octreotide levels (C max ) were 33% lower following oral administration compared to the subcutaneous route." |
| Distribution | "In healthy volunteers, the distribution half-life (t α½ ) of octreotide acetate from plasma after subcutaneous administration was 0.2 h, the volume of distribution (Vdss) was estimated to be 13.6 L, and the total body clearance ranged from 7–10 L/hr. In blood, the distribution into the erythrocytes was found to be negligible and about 65% was bound in the plasma in a concentration-independent manner." |
| Elimination | "According to data obtained with the immediate-release octreotide subcutaneous injection, approximately 32% of the dose is excreted unchanged in the urine." |

Source: [DailyMed: Mycapssa (octreotide) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58d80bc6-bdfb-4908-93e7-aace447c8d1a), label version 2025-07-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-octreotide-1 -->

## Safety Considerations

- **Contraindication-related conditions (knowledge graph, not label text)**: The knowledge graph links octreotide to caution or contraindication in these conditions:
  - Metabolic: hyperglycaemia, hypoglycaemia, diabetes mellitus, diabetic ketoacidosis, vitamin B12 deficiency
  - Thyroid: hypothyroidism, myxedema, congenital hypothyroidism
  - Liver, biliary and gastrointestinal: cirrhosis of the liver, liver disease, gallbladder disease, cholelithiasis, cholecystolithiasis, choledocholithiasis, ileus, intestinal obstruction
  - Cardiac: sudden cardiac arrest, heart conduction disease
  - Renal: kidney failure, uremia
- **Drug Interactions**: 100 interactions were found, and the 20 returned are all rated Moderate. They are mainly glucose-lowering drugs, which fits octreotide's effect on blood glucose. Examples include:
  - Insulins (aspart, degludec, detemir, glargine, glulisine, human)
  - Metformin
  - Sulfonylureas (chlorpropamide, glimepiride)
  - GLP-1 agonists (albiglutide, dulaglutide, semaglutide)
  - SGLT2 inhibitors (canagliflozin, dapagliflozin, empagliflozin)
  - DPP-4 inhibitors (alogliptin, linagliptin)
  - Acarbose

Please refer to the package insert for warnings and formal contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support for either predicted indication is the model score. There are no clinical trials or publications, the mechanism of action is not available, and both indications are benign conditions with low-risk standard care.

<!-- review:begin nz-lic-20261106-octreotide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no clinical trials or publications, the mechanism of action is not available, and both indications are benign conditions with low-risk standard care. Octreotide is marketed in New Zealand, with 11 of 11 licences valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-octreotide-2 -->

**To proceed, the following is needed:**
- Mechanism of action data (for example from DrugBank) and an assessment of somatostatin receptor expression in vulvar or follicular epithelium
- Package insert warnings and contraindications from Medsafe, which are required before safety screening
- Preclinical or case-level evidence of benefit in inverted follicular keratosis or seborrheic keratosis
- Confirmation of current New Zealand supply
- Route and formulation compatibility assessment (for example, whether a topical approach is plausible instead of an injection)

<!-- review:begin nz-lic-20261106-octreotide-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirmation of current New Zealand supply (11 of 11 licences are valid)" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-octreotide-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 11 licences are valid, and no approved indication text is recorded" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Octreotide is marketed in New Zealand, with 11 of 11 licences valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "(11 of 11 licences are valid)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Sandostatin (octreotide acetate) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4e2c9856-1836-49f0-9472-4dbeeb408f39) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Mycapssa (octreotide) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58d80bc6-bdfb-4908-93e7-aace447c8d1a) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

