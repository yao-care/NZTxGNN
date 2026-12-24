---
layout: default
title: Dipyridamole
parent: Model Prediction Only (L5)
nav_order: 157
evidence_level: L5
indication_count: 6
monitor_inn: "DIPYRIDAMOLE"
predicted_indications: ["sick sinus syndrome 2, autosomal dominant", "sarcoglycanopathy", "Wildervanck syndrome", "macrocephaly, dysmorphic facies, and psychomotor retardation", "cavernous sinus thrombosis", "lateral sinus thrombosis"]
last_modified_at: 2026-11-24
description: "Dipyridamole: predicted new indication Sick sinus syndrome 2, autosomal dominant (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Dipyridamole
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

## Dipyridamole: Sick sinus syndrome 2, autosomal dominant
{: .text-alpha }

## One-Sentence Summary

Dipyridamole is an antiplatelet agent that raises adenosine levels, and in the Pharmac Schedule data compiled for this report it appears as a modified-release capsule.
The TxGNN model predicts it may be effective for **sick sinus syndrome 2, autosomal dominant**, with a score of **0.9989**.
No clinical trials or publications were found for this disease, so the prediction rests on the model alone.

<!-- review:begin nz-lic-20261201s-dipyridamole-1 -->

> **Review correction (2026-12-01)**: Originally stated: "and it is marketed in New Zealand as a modified-release capsule." Removed fixed Schedule counts or status (review 2026-12-01): they change with the weekly Pharmac Schedule data. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261201s-dipyridamole-1 -->

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Sick sinus syndrome 2, autosomal dominant |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for dipyridamole: "Dipyridamole inhibits the uptake of adenosine into platelets, endothelial cells and erythrocytes in vitro and in vivo; the inhibition occurs in a dose-dependent manner at therapeutic concentrations (0.5 to 1.9 mcg/mL). This inhibition results in an increase in local concentrations of adenosine which acts on the platelet A 2 -receptor thereby stimulating platelet adenylate cyclase and increasing platelet cyclic-3',5'-adenosine monophosphate (cAMP) levels." ([DailyMed: dipyridamole prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=226099e2-70bb-4b9b-bb52-c20fbca2aec5), label version 2026-04-29; accessed 2026-11-19.) Dipyridamole is generally known to inhibit platelet aggregation and to raise adenosine levels by blocking its reuptake.

The link to this predicted disease is weak. Sick sinus syndrome 2 is an inherited disorder of the heart's natural pacemaker (the sinoatrial node), of the channelopathy type. A speculative connection could involve adenosine signalling in sinus node function. However, higher adenosine can slow sinus node activity and may worsen slow heart rhythms, so this is a potential safety concern, not a therapeutic rationale. Dipyridamole has no plausible disease-modifying role in a genetic channel disorder.

The high score (0.9989, model rank 1440) is a model output only. It should not be read as evidence of benefit.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

<!-- review:begin nz-lic-20261106-dipyridamole-1 -->

> **Review correction (2026-11-06)**: Originally stated: "One licence is valid, for a single-ingredient product." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dipyridamole-1 -->

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2710919 | Dipyridamole - Strides | Dipyridamole | Cap modified-release 200 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-dipyridamole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for dipyridamole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "and Metabolism Following an oral dose of dipyridamole tablets, the average time to peak concentration is about 75 minutes. The decline in plasma concentration following a dose of dipyridamole tablets fits a two-compartment model. The alpha half-life (the initial decline following peak concentration) is approximately 40 minutes. The beta half-life (the terminal decline in plasma concentration) is approximately 10 hours." |

Source: [DailyMed: dipyridamole prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a18b2af5-7c4a-4b7f-92c7-8a76e34da373), label version 2026-04-15; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-dipyridamole-1 -->

## Safety Considerations

- **Conditions listed as contraindications in the underlying relationship data (not label text):** kidney disease, liver disease, gallbladder disease, thrombocytopenia, peptic ulcer disease (including active), hypotensive disorder, gout, hemophilia, acute coronary syndrome, myocardial infarction, coronary thrombosis, anaemia, hemoglobinopathy, thrombocytopenic purpura, gastritis, Reye syndrome, Alzheimer disease, Pick disease, and others. These should be verified against the official package insert.
- **Drug Interactions:** 100 interactions were found in total. The ones graded Moderate are dexfenfluramine, sibutramine and fenfluramine. Others, such as acetylsalicylic acid, cimetidine, omeprazole, pantoprazole, metformin, morphine and simvastatin, are listed with an unknown severity grade.
- **Disease-specific concern:** Because dipyridamole raises adenosine, it may slow sinus node activity and worsen bradyarrhythmia, which is directly relevant to sick sinus syndrome.

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score, with no trials or publications for this disease. The adenosine-related effect on the sinus node raises a safety concern rather than a benefit.

**To proceed, the following is needed:**
- Any clinical or preclinical evidence directly studying dipyridamole in sick sinus syndrome 2
- Mechanism of action data
- Package insert warnings and contraindications from Medsafe
- A cardiac safety assessment, focused on bradyarrhythmia, before any further consideration

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "One licence is valid, for a single-ingredient product" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: dipyridamole prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=226099e2-70bb-4b9b-bb52-c20fbca2aec5) |
| 2026-12-01 | "marketed in New Zealand as a modified-release capsule" → appears in the Pharmac Schedule data as a modified-release capsule | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: dipyridamole prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a18b2af5-7c4a-4b7f-92c7-8a76e34da373) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

