---
layout: default
title: Fluticasone
parent: Model Prediction Only (L5)
nav_order: 211
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
description: "Fluticasone: predicted new indication Migraine disorder (evidence level L5). Approved use: Not available"
monitor_inn: "FLUTICASONE"
drugbank_id: DB13867
predicted_indications: ["migraine disorder", "Prinzmetal angina", "migraine with brainstem aura"]
---

# Fluticasone
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Fluticasone: From Inhaled Respiratory Therapy to Migraine Disorder
{: .text-alpha }

## One-Sentence Summary

The TxGNN model predicts it may be effective for **migraine disorder**, but there are currently **0 clinical trials** and only **1 publication**, and that publication addresses adverse events rather than benefit.
This prediction rests on the model alone and is not yet backed by clinical evidence.

<!-- review:begin nz-lic-20261106-fluticasone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Fluticasone is an inhaled glucocorticoid, marketed in New Zealand as Flixotide aerosol inhalers and Accuhaler powder inhalers, and all 6 of its New Zealand licences are valid. The TxGNN model predicts it may be effective for **migraine disorder**, but there are currently **0 clinical trials** and only **1 publication**, and that publication addresses adverse events rather than benefit." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluticasone-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not available (no approved indication text in the New Zealand licence records) |
| Predicted New Indication | Migraine disorder |
| TxGNN Prediction Score | 0.9920 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (13 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 13 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for fluticasone: "Fluticasone propionate is a synthetic trifluorinated corticosteroid with anti-inflammatory activity. Fluticasone propionate has been shown in vitro to exhibit a binding affinity for the human glucocorticoid receptor that is 18 times that of dexamethasone, almost twice that of beclomethasone-17-monopropionate (BMP), the active metabolite of beclomethasone dipropionate, and over 3 times that of budesonide." ([DailyMed: Xhance (fluticasone propionate) prescribing information, Paratek Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=44fcea33-8cfa-3a5c-e063-6394a90aafb2), label version 2026-10-23; accessed 2026-11-19.) Fluticasone is known to be a glucocorticoid with anti-inflammatory activity. Neurogenic inflammation and sensitization of the trigeminovascular system are thought to be involved in migraine, which gives a plausible but unverified link.

The TxGNN score is very high (0.9920), but it comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The data compiled for this report contain no mechanistic, preclinical or clinical study supporting a benefit in migraine.

The only retrieved publication is a review of neuropsychiatric disturbances reported with intranasal corticosteroids. It deals with adverse events, not therapeutic benefit. It does not support efficacy in migraine and may point to a neurological safety concern.

Two other predictions were also generated, and neither has any clinical trial or literature support:
- **Prinzmetal angina** (score 0.9919): any link would be speculative, via anti-inflammatory effects on vascular tone.
- **Migraine with brainstem aura** (score 0.9909): a rare migraine subtype. The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

<!-- review:begin nz-lic-20261106-fluticasone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "One further cancelled authorization (472859, Flixotide aerosol inhaler, 125 mcg per dose) is not shown. All 6 authorizations are single-ingredient products and are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluticasone-2 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [18681087](https://pubmed.ncbi.nlm.nih.gov/18681087/) | 2008 | Review | Annals of Allergy, Asthma & Immunology | Review of WHO pharmacovigilance reports of neuropsychiatric disturbances during intranasal corticosteroid use. It concerns adverse events, not efficacy in migraine. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 472859 | Flixotide | Fluticasone | Aerosol inhaler, 125 mcg per dose | Yes |
| 472867 | Flixotide | Fluticasone | Aerosol inhaler, 250 mcg per dose | Yes |
| 2004887 | Flixotide | Fluticasone | Aerosol inhaler, 50 mcg per dose | Yes |
| 402974 | Flixotide Accuhaler | Fluticasone | Powder for inhalation, 100 mcg per dose | Yes |
| 402990 | Flixotide Accuhaler | Fluticasone | Powder for inhalation, 250 mcg per dose | Yes |
| 402958 | Flixotide Accuhaler | Fluticasone | Powder for inhalation, 50 mcg per dose | Yes |
| 2407000 | Flixonase Hayfever & Allergy | Fluticasone propionate | Metered aqueous nasal spray, 50 mcg per dose | Yes |
| 2674904 | Trelegy Ellipta | Fluticasone furoate with umeclidinium and vilanterol | Powder for inhalation fluticasone furoate 100 mcg… | Yes |
| 2494299 | Breo Ellipta | Fluticasone furoate with vilanterol | Powder for inhalation 100 mcg with vilanterol 25… | Yes |
| 2120208 | Seretide | Fluticasone with salmeterol | Aerosol inhaler 125 mcg with salmeterol 25 mcg | Yes |
| 2120194 | Seretide | Fluticasone with salmeterol | Aerosol inhaler 50 mcg with salmeterol 25 mcg | Yes |
| 2120216 | Seretide Accuhaler | Fluticasone with salmeterol | Powder for inhalation 100 mcg with salmeterol 50… | Yes |
| 2120224 | Seretide Accuhaler | Fluticasone with salmeterol | Powder for inhalation 250 mcg with salmeterol 50… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-fluticasone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for fluticasone (listed in the United States as fluticasone propionate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Fluticasone propionate acts locally in the lung; therefore, plasma levels do not predict therapeutic effect. Trials using oral dosing of labeled and unlabeled drug have demonstrated that the oral systemic bioavailability of fluticasone propionate is negligible (&lt;1%), primarily due to incomplete absorption and presystemic metabolism in the gut and liver." |
| Distribution | "Following intravenous administration, the initial disposition phase for fluticasone propionate was rapid and consistent with its high lipid solubility and tissue binding. The volume of distribution averaged 4.2 L/kg." |
| Elimination | "Following intravenous dosing, fluticasone propionate showed polyexponential kinetics and had a terminal elimination half-life of approximately 7.8 hours. The total clearance of fluticasone propionate is high (average, 1,093 mL/min), with renal clearance accounting for &lt;0.02% of the total." |
| Metabolism | "The only circulating metabolite detected in man is the 17β-carboxylic acid derivative of fluticasone propionate, which is formed through the CYP3A4 pathway. This metabolite had less affinity (approximately 1/2,000) than the parent drug for the glucocorticoid receptor of human lung cytosol in vitro and negligible pharmacological activity in animal studies." |

Source: [DailyMed: fluticasone propionate prescribing information, Teva Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=531fac72-94c4-44e1-a40e-3719823e670e), label version 2022-04-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-fluticasone-1 -->

<!-- review:begin nz-lsmpc-20261225-fluticasone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Flixotide, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> FLIXOTIDE is indicated in adults and children aged from 1 year and above for prophylactic treatment of asthma.
> Fluticasone propionate has a marked anti-inflammatory effect in the lungs.

Source: [Flixotide — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FlixotideCFCfree.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2004887; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-fluticasone-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified. Those with a graded severity are:
  - **Clarithromycin**: Major
  - **Aprepitant**: Moderate
  - **Inhaled rapid-acting human insulin**: Moderate

  Other listed interacting drugs have no severity grade, including triamcinolone, prednisone, simvastatin, omeprazole, morphine and doxycycline.
- **Neuropsychiatric signal**: The only retrieved publication reports neuropsychiatric disturbances with intranasal corticosteroids. This is relevant when considering a neurological indication.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the model score (L5). There are no clinical trials, and the single publication concerns adverse events rather than benefit. Package insert safety data and mechanism data are missing.

<!-- review:begin nz-lic-20261106-fluticasone-3 -->

> **Review correction (2026-11-06)**: Originally stated: "All 6 New Zealand licences are valid, but package insert safety data and mechanism data are missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluticasone-3 -->

**To proceed, the following is needed:**
- Mechanism of action data, to assess whether a link to migraine pathophysiology is credible
- Package insert warnings and contraindications from Medsafe, which is a blocking gap for safety screening
- Preclinical or clinical evidence of benefit in migraine
- An assessment of the neuropsychiatric safety signal
- An assessment of route compatibility

<!-- review:begin nz-lic-20261106-fluticasone-4 -->

> **Review correction (2026-11-06)**: Originally stated: "An assessment of route compatibility, since only inhaled forms were licensed / A decision on whether any product would be re-registered, given the cancelled market status" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluticasone-4 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Fluticasone is an inhaled glucocorticoid, marketed in New Zealand as Flixotide aerosol inhalers and Accuhaler powder inhalers, and all 6 of " | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "One further cancelled authorization (472859, Flixotide aerosol inhaler, 125 mcg per dose) is not shown. All 6 authorizations are single-ingr" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "All 6 New Zealand licences are valid, but p" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since only inhaled forms were licensed - A decision on whether any product would be re-registered, given the cancelled market status" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available for this drug" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Xhance (fluticasone propionate) prescribing information, Paratek Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=44fcea33-8cfa-3a5c-e063-6394a90aafb2) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: fluticasone propionate prescribing information, Teva Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=531fac72-94c4-44e1-a40e-3719823e670e) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Flixotide added as a quotation | Added a sourced section | [Flixotide — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FlixotideCFCfree.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

