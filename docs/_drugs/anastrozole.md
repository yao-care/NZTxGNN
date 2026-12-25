---
layout: default
title: Anastrozole
parent: Model Prediction Only (L5)
nav_order: 40
evidence_level: L5
indication_count: 5
monitor_inn: "ANASTROZOLE"
predicted_indications: ["neuroblastoma", "vertebral anomalies and variable endocrine and T-cell dysfunction", "ganglioneuroblastoma (disease)", "retroperitoneal neoplasm", "monocytic leukemia"]
last_modified_at: 2026-11-19
description: "Anastrozole: predicted new indication neuroblastoma (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Anastrozole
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

## Anastrozole: aromatase inhibitor → neuroblastoma
{: .text-alpha }

## One-Sentence Summary

Anastrozole is an aromatase inhibitor (hormone-modulating drug), and its approved indication is not recorded in the local data.
The TxGNN model predicts it may be effective for **neuroblastoma**, with a score of 0.9953.
There are **no clinical trials** and **no publications** directly studying this disease, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | neuroblastoma |
| TxGNN Prediction Score | 0.9953 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for anastrozole: "The growth of many cancers of the breast is stimulated or maintained by estrogens. In postmenopausal women, estrogens are mainly derived from the action of the aromatase enzyme, which converts adrenal androgens (primarily androstenedione and testosterone) to estrone and estradiol. […] Anastrozole is a selective non-steroidal aromatase inhibitor." ([DailyMed: Arimidex (anastrozole) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acbfaaa9-503c-4691-9828-76a7146ed6de), label version 2026-03-02; accessed 2026-11-19.) Anastrozole is known as an aromatase inhibitor, which lowers oestrogen production. Whether this mechanism could apply to neuroblastoma is not established in the data compiled for this report.

Neuroblastoma is a childhood tumour arising from neural crest cells and is not typically driven by hormones. A possible link through hormone or aromatase-related signalling is speculative and has no supporting evidence here. The high score is a computational prediction only, and the mechanistic rationale is weak.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2520079 | Anatrole | Anastrozole | Tab 1 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-anastrozole-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Anatrole, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Treatment of early breast cancer in hormone receptor positive postmenopausal women.
> • Adjuvant treatment of early breast cancer in hormone receptor positive postmenopausal women who have received 2 to 3 years of adjuvant tamoxifen.

Source: [Anatrole — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/anatroletab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2520079; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-anastrozole-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted hormonal therapy (aromatase inhibitor); not a conventional cytotoxic |
| Myelosuppression Risk | Low |
| Emetogenicity Classification | Low |
| Monitoring Items | Please refer to the package insert warnings and precautions |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-anastrozole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for anastrozole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Inhibition of aromatase activity is primarily due to anastrozole, the parent drug. Absorption of anastrozole is rapid and maximum plasma concentrations typically occur within 2 hours of dosing under fasted conditions." |
| Distribution | "Steady-state plasma levels are approximately 3- to 4-fold higher than levels observed after a single dose of anastrozole tablets. Plasma concentrations approach steady-state levels at about 7 days of once daily dosing." |
| Metabolism | "Metabolism of anastrozole occurs by N-dealkylation, hydroxylation and glucuronidation. Three metabolites of anastrozole (triazole, a glucuronide conjugate of hydroxy-anastrozole, and a glucuronide conjugate of anastrozole itself) have been identified in human plasma and urine." |
| Excretion | "Eighty-five percent of radiolabeled anastrozole was recovered in feces and urine. Hepatic metabolism accounts for approximately 85% of anastrozole elimination." |

Source: [DailyMed: anastrozole prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dface914-5135-4136-82f4-75429b496a35), label version 2025-08-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-anastrozole-1 -->

## Safety Considerations

- **Conditions flagged for caution:** myocardial ischemia and coronary artery disease are listed as contraindication-related conditions in the compiled data. This is not taken from label text and should be checked against the package insert.
- **Drug Interactions:** 100 potential interactions were identified, but severity levels are unclassified. Examples include bupropion, pantoprazole, glimepiride, morphine, metformin, omeprazole, rosiglitazone, simvastatin, prednisone and acetylsalicylic acid.

Please refer to the package insert for further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the model score. There are no trials or publications on neuroblastoma, and the mechanistic link is weak because neuroblastoma is not typically hormone-driven.

**To proceed, the following is needed:**
- Preclinical or mechanistic evidence that aromatase inhibition affects neuroblastoma
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data
- Classification of the severity of the listed drug interactions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Arimidex (anastrozole) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acbfaaa9-503c-4691-9828-76a7146ed6de) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: anastrozole prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dface914-5135-4136-82f4-75429b496a35) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Anatrole added as a quotation | Added a sourced section | [Anatrole — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/anatroletab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

