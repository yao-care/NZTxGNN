---
layout: default
title: Ethinylestradiol
parent: Model Prediction Only (L5)
nav_order: 186
evidence_level: L5
indication_count: 1
last_modified_at: 2026-12-01
monitor_inn: "ethinylestradiol"
predicted_indications: ["zinc, elevated plasma"]
description: "Ethinylestradiol: predicted new indication Zinc, elevated plasma (evidence level L5). In New Zealand: 7 Pharmac Schedule items"
---

# Ethinylestradiol
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Ethinylestradiol: Zinc, elevated plasma
{: .text-alpha }

## One-Sentence Summary

Ethinylestradiol is a synthetic estrogen, used mainly in combined oral contraceptives.
The TxGNN model predicts it may be effective for **elevated plasma zinc**, but there are **0 clinical trials** and **0 publications** supporting this direction.
The prediction is model-derived only.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Zinc, elevated plasma |
| TxGNN Prediction Score | 0.9963 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (7 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 7 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for norgestimate and ethinyl estradiol (a combination product containing ethinylestradiol): "While the combination of ethinyl estradiol and norgestimate increases sex hormone-binding globulin (SHBG) and decreases free testosterone, the relationship between these changes and a decrease in the severity of facial acne in otherwise healthy women with this skin condition has not been established." ([DailyMed: Tri-Sprintec (norgestimate and ethinyl estradiol) prescribing information, Preferred Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1f8b9aad-f31f-4cda-861d-c08a977fc923), label version 2026-10-12; accessed 2026-12-01.) Ethinylestradiol is a synthetic estrogen found in combined contraceptive products in New Zealand, such as those paired with norethisterone, levonorgestrel or desogestrel.

Estrogens are reported to influence circulating trace-element levels. For example, they can raise serum copper and ceruloplasmin and alter zinc distribution through changes in binding proteins such as albumin and alpha-2-macroglobulin. This is a plausible but unverified biological connection, and the direction of any effect on plasma zinc is uncertain.

Elevated plasma zinc is a laboratory finding rather than a typical treatment target, so no therapeutic rationale is evident. The high TxGNN score (rank 2283) should be treated as a model output only, not as evidence of benefit.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

<!-- review:begin nz-lic-20261106-ethinylestradiol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 7 licences are valid, and no approved indication text is recorded for them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ethinylestradiol-1 -->

<!-- review:begin nz-lic-20261106-ethinylestradiol-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Two further cancelled licences are not shown: Ginet (2455455) and Lo-Oralcon 20 ED (2637111)." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ethinylestradiol-2 -->

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2455455 | Ginet | Cyproterone acetate with ethinyloestradiol | Tab 2 mg with ethinyloestradiol 35 mcg and 7 iner… | Yes |
| 682055 | Mercilon 28 | Ethinyloestradiol with desogestrel | Tab 20 mcg with desogestrel 150 mcg and 7 inert t… | Yes |
| 2637111 | Lo-Oralcon 20 ED | Ethinyloestradiol with levonorgestrel | Tab 20 mcg with levonorgestrel 100 mcg and 7 iner… | Yes |
| 2637138 | Oralcon 30 ED | Ethinyloestradiol with levonorgestrel | Tab 30 mcg with levonorgestrel 150 mcg and 7 iner… | Yes |
| 303542 | Brevinor 1/28 | Ethinyloestradiol with norethisterone | Tab 35 mcg with norethisterone 1 mg and 7 inert t… | Yes |
| 2636077 | Norimin | Ethinyloestradiol with norethisterone | Tab 35 mcg with norethisterone 500 mcg and 7 iner… | Yes |
| 410691 | Norimin | Ethinyloestradiol with norethisterone | Tab 35 mcg with norethisterone 500 mcg and 7 iner… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text)**: hypertension and hypertensive disorders, epilepsy, anxiety and neurotic disorders, dysthymic disorder, porphyria (including inherited forms), kidney disease, liver disease, gallbladder disease, hyperglycaemia, diabetes mellitus and diabetic ketoacidosis, congestive heart failure, hypercalcaemia (including humoral hypercalcaemia of malignancy), adrenocortical insufficiency and Addison disease, hypothyroidism (including myxedema and congenital hypothyroidism), systemic lupus erythematosus, asthma (including intrinsic and allergic), benign prostatic hyperplasia, and pyoureter.
- **Drug Interactions**: 412 interactions were identified in total. The main ones listed are mostly Moderate.
  - Antidiabetic agents: acarbose, acetohexamide, albiglutide, alogliptin, chlorpropamide, dulaglutide, empagliflozin, glimepiride, glipizide, glyburide.
  - Corticosteroids: betamethasone, budesonide, dexamethasone.
  - Antibiotics: doxycycline, amoxicillin, clarithromycin.
  - Others: chenodeoxycholic acid, eliglustat.
  - Minor interactions: ascorbic acid, cimetidine.

Please refer to the package insert for authoritative warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials, no literature and no established mechanistic link. Elevated plasma zinc is a laboratory finding rather than a disease with a therapeutic target.

<!-- review:begin nz-lic-20261106-ethinylestradiol-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Elevated plasma zinc is a laboratory finding rather than a disease with a therapeutic target. In addition, this drug is marketed in this country, with 7 valid licences out of 7." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ethinylestradiol-3 -->

**To proceed, the following is needed:**
- Mechanism of action data for ethinylestradiol
- Package insert warnings and contraindications from Medsafe
- Evidence that elevated plasma zinc is a clinically meaningful treatment target, and that estrogens lower zinc levels
- A route and formulation compatibility assessment
- A safety review against the long list of knowledge-graph contraindications and drug interactions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 7 licences are valid, and no approved indication text is recorded for them" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Two further cancelled licences are not shown: Ginet (2455455) and Lo-Oralcon 20 ED (2637111)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "In addition, this drug is marketed in this country, with 7 valid licences out of 7" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tri-Sprintec (norgestimate and ethinyl estradiol) prescribing information, Preferred Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1f8b9aad-f31f-4cda-861d-c08a977fc923) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

