---
layout: default
title: Verapamil
parent: Model Prediction Only (L5)
nav_order: 478
drugbank_id: DB00661
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "Verapamil"
predicted_indications: ["obsolete bundle branch block", "malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "periodic paralysis with transient compartment-like syndrome"]
description: "Verapamil: predicted new indication Obsolete bundle branch block (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Verapamil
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

## Verapamil: Obsolete bundle branch block
{: .text-alpha }

## One-Sentence Summary

Verapamil is an L-type calcium channel blocker, originally used for hypertension, atrial fibrillation, angina and ventricular tachycardia.
The TxGNN model predicts it may be effective for **obsolete bundle branch block** (a deprecated disease term), but this rests on the model score alone, with **0 clinical trials** and **0 publications** supporting this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Obsolete bundle branch block |
| TxGNN Prediction Score | 0.9962 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for verapamil: "Essential hypertension: Verapamil exerts antihypertensive effects by decreasing systemic vascular resistance, usually without orthostatic decreases in blood pressure or reflex tachycardia; bradycardia (rate less than 50 beats/min) is uncommon (1.4%). During isometric or dynamic exercise, verapamil hydrochloride does not alter systolic cardiac function in patients with normal ventricular function." ([DailyMed: verapamil hydrochloride prescribing information, Preferred Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=af1249b0-e889-4f02-bdc2-54862de0545e), label version 2026-10-30; accessed 2026-11-19.) Based on known information, verapamil is a calcium channel blocker, and its efficacy in hypertension and supraventricular and ventricular arrhythmias is established. Data compiled for this report show it acts on L-type calcium channels (Cav1.1–1.4) and also interacts with other ion channels and CYP3A4.

The link to the predicted indication is weak. Verapamil slows atrioventricular nodal conduction. Bundle branch block is a conduction defect in the His-Purkinje system, so slowing conduction could worsen it rather than treat it. The very high score (0.9962) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The disease term is marked obsolete, so there is no clear clinical target.

Other top-ranked predictions are closer to the original indication but also lack clinical data:
- **Malignant hypertensive renal disease** (0.9927) and **malignant renovascular hypertension** (0.9927): plausible through vasodilation, but non-dihydropyridine calcium channel blockers are not first-line for malignant hypertension. The two publications retrieved for the latter are tangential (aldosterone/renin ratio confounders; a paediatric renal myofibromatosis case).
- **Pulmonary hypertension** (two subtypes, 0.9926): calcium channel blockers may help vasoreactive subsets, but verapamil's negative inotropic effect carries a risk of right heart failure. In lung disease or hypoxia, blunting hypoxic vasoconstriction may impair gas exchange.
- **Braddock syndrome** (0.9915) and **periodic paralysis with transient compartment-like syndrome** (0.9908): no clear mechanistic link or only a speculative one.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for the top-ranked prediction. Literature retrieved for lower-ranked predictions is mostly off-target (arrhythmia reviews, migraine, retinal neuroprotection, in vitro and animal hypoxia studies) and does not test verapamil in the predicted conditions.

<!-- review:begin nz-lic-20261106-verapamil-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All six licences are valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-verapamil-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2535351 | Isoptin | Verapamil hydrochloride | Inj 2.5 mg per ml, 2 ml ampoule | Yes |
| 2535327 | Isoptin | Verapamil hydrochloride | Tab 40 mg | Yes |
| 2535335 | Isoptin | Verapamil hydrochloride | Tab 80 mg | Yes |
| 2571897 | Isoptin SR | Verapamil hydrochloride | Tab long-acting 120 mg | Yes |
| 2579391 | Isoptin Retard | Verapamil hydrochloride | Tab long-acting 120 mg | Yes |
| 2535343 | Isoptin SR | Verapamil hydrochloride | Tab long-acting 240 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-verapamil-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for verapamil (listed in the United States as verapamil hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In a study in 5 subjects with oral immediate-release verapamil, the systemic bioavailability was from 33% to 65% for the R enantiomer and from 13% to 34% for the S enantiomer." |
| Metabolism and Excretion | "Orally administered verapamil undergoes extensive metabolism in the liver. Verapamil is metabolized by O-demethylation (25%) and N-dealkylation (40%), and is subject to pre-systemic hepatic metabolism with elimination of up to 80% of the dose." |

Source: [DailyMed: verapamil hydrochloride prescribing information, Wilshire Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f665d08-e1e4-422a-88c2-d8834abf9e1a), label version 2024-11-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-verapamil-1 -->

<!-- review:begin nz-lsmpc-20261225-verapamil-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Isoptin SR, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Isoptin SR
> • Essential hypertension
> • Secondary prevention post myocardial infarction - for secondary prevention after acute myocardial infarction, especially where  blocking agents are not tolerated such as in patients with asthma, diabetes, peripheral vascular disease with intermittent claudication, etc.

Source: [Isoptin SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/IsoptintabSRtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2535343; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-verapamil-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (graph associations, not label text): heart failure, atrioventricular block, hypotensive disorder, aortic stenosis, hypertrophic cardiomyopathy, ventricular tachycardia (certain forms), myasthenia gravis and other neuromuscular junction disease, kidney disease, liver disease, gallbladder disease, angioedema (several forms), neutropenia, agranulocytosis, renal artery obstruction, and connective tissue, bone and cartilage disease.
- **Drug Interactions**: The interaction query returned 13 entries, which are pharmacological target interactions rather than graded drug-drug interactions. They include L-type calcium channels (Cav1.1–1.4), two-pore channels (TPC1, TPC2), several potassium channels (Kir3.2, Kv1.7, Kv1.8, Kv3.2), NALCN, the plasma membrane monoamine transporter, and CYP3A4. CYP3A4 is the most clinically relevant for co-medication. The records also note that verapamil improved the in vitro activity of another agent against *Mycobacterium tuberculosis* and *M. abscessus*.

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score. There are no trials or relevant literature, the disease term is obsolete, and verapamil's conduction-slowing action could be harmful in bundle branch block.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data
- A current, non-obsolete disease definition and clinical rationale for the predicted indication
- Consideration of better-supported candidates among the other predictions, such as hypertensive end-organ disease, with disease-specific clinical data
- Clarification of the regulatory pathway

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All six licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: verapamil hydrochloride prescribing information, Preferred Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=af1249b0-e889-4f02-bdc2-54862de0545e) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism and Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: verapamil hydrochloride prescribing information, Wilshire Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f665d08-e1e4-422a-88c2-d8834abf9e1a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Isoptin SR added as a quotation | Added a sourced section | [Isoptin SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/IsoptintabSRtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

