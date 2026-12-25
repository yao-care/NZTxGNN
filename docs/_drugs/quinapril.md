---
layout: default
title: Quinapril
parent: Model Prediction Only (L5)
nav_order: 396
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "QUINAPRIL"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome"]
description: "Quinapril: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Quinapril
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

## Quinapril: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Quinapril is an ACE inhibitor originally used to treat hypertension.
but there are currently **0 clinical trials** and **0 publications** supporting this specific prediction. The evidence is model prediction plus indirect class-level reasoning only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for quinapril: "Quinapril is deesterified to the principal metabolite, quinaprilat, which is an inhibitor of ACE activity in human subjects and animals. ACE is apeptidyl dipeptidase that catalyzes the conversion of angiotensin I to the vasoconstrictor, angiotensin II." ([DailyMed: quinapril prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f33dbbb1-1a4a-42b0-a5c5-3ac905823206), label version 2021-01-01; accessed 2026-11-19.) Based on known information, quinapril belongs to the ACE inhibitor class, its efficacy in hypertension is established, and mechanistically it may be applicable to renovascular hypertension, which is strongly driven by activation of the renin-angiotensin system.

The predicted indication is essentially an extension of the approved hypertension indication rather than a true repurposing. The high TxGNN score likely reflects closeness to hypertension in the disease ontology rather than new biological insight. ACE inhibitors also carry a known risk of acute renal function decline in bilateral renal artery stenosis, which is directly relevant to this indication.

Other predicted indications are weaker or similar in nature:

| Rank | Predicted Indication | Score | Evidence Level | Note |
|------|------|------|------|------|
| 2 | Malignant hypertensive renal disease | 0.9986 | L5 | RAS blockade is plausible (class-level, indirect); close to the approved indication |
| 3 | Pulmonary hypertension, unclear multifactorial mechanism | 0.9985 | L5 | Prediction only; ACE inhibitors have not shown reliable clinical benefit |
| 4 | Pulmonary hypertension owing to lung disease and/or hypoxia | 0.9985 | L5 | One animal study; flagged as a research question |
| 5 | Braddock syndrome | 0.9979 | L5 | No mechanistic rationale or evidence identified |

For rank 4, a 1996 animal study (PMID 8873672) reported that quinapril reduced hypoxic pulmonary hypertension and vascular remodeling. It is preclinical only, and vasodilators can worsen gas exchange in hypoxic lung disease.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

For the rank 4 indication (pulmonary hypertension owing to lung disease and/or hypoxia), the following preclinical publications were found:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [8873672](https://pubmed.ncbi.nlm.nih.gov/8873672/) | 1996 | Animal study | Circulation | Inhibiting tissue ACE with quinapril reduced hypoxic pulmonary hypertension and pulmonary vascular remodeling |
| [8720418](https://pubmed.ncbi.nlm.nih.gov/8720418/) | 1996 | Animal study | J Cardiovasc Pharmacol | Quinapril preserved left ventricular function and energy metabolism in rats after myocardial infarction (not directly relevant to pulmonary hypertension) |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2427885 | Arrow-Quinapril 10 | Quinapril | Tab 10 mg | Yes |
| 2427893 | Arrow-Quinapril 20 | Quinapril | Tab 20 mg | Yes |
| 2427877 | Arrow-Quinapril 5 | Quinapril | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-quinapril-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for quinapril. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "and Metabolism: Following oral administration, peak plasma quinapril concentrations are observed within one hour. Based on recovery of quinapril and its metabolites in urine, the extent of absorption is at least 60%. The rate and extent of quinapril absorption are diminished moderately (approximately 25 to 30%) when quinapril tablets are administered during a high-fat meal. Following absorption, quinapril is deesterified to its major active metabolite, quinaprilat (about 38% of oral dose), and to other minor inactive metabolites." |

Source: [DailyMed: quinapril prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f33dbbb1-1a4a-42b0-a5c5-3ac905823206), label version 2021-01-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-quinapril-1 -->

<!-- review:begin nz-lsmpc-20261225-quinapril-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Quinapril 5, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Hypertension
> Quinapril is indicated for the treatment of essential hypertension. Quinapril is effective as monotherapy or concomitantly with diuretics and beta-blockers in patients with hypertension.

Source: [Arrow - Quinapril 5 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/ArrowQuinapriltab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2427877; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-quinapril-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report; please refer to the package insert for label safety information.

- **Contraindication-related conditions (from the knowledge graph, not label text)**: kidney disease, anuria, angioedema (including hereditary, acquired and RAAS-blocker-induced forms), pancreatitis, liver disease, hepatic encephalopathy/coma, gallbladder disease, systemic lupus erythematosus, connective tissue disease, diabetes mellitus and diabetic ketoacidosis, potassium deficiency, hypotensive disorder, neutropenia, agranulocytosis, hyperparathyroidism, gout, neonatal jaundice, and bone and cartilage disease.
- **Drug Interactions**: 100 interactions were recorded; the first 20 retrieved are mostly Moderate. The one **Major** interaction listed is with **potassium citrate** (hyperkalaemia risk). Moderate interactions include metformin, aspirin, corticosteroids (hydrocortisone, dexamethasone, betamethasone, budesonide, triamcinolone), SGLT2 inhibitors (canagliflozin, dapagliflozin), chlorpropamide, morphine, bupropion, atropine, tetracyclines (doxycycline, tetracycline), and several laxatives and bowel preparations. The remaining 80 were not itemized in the data.
- **Indication-specific concern**: ACE inhibitors may cause acute renal function decline in bilateral renal artery stenosis, which is relevant to the top predicted indication.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction is a closely related extension of the approved hypertension use, with no trials or publications for quinapril in this indication, and the high score likely reflects ontology proximity.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking data gap)
- Mechanism of action data (for example from DrugBank)
- Quinapril-specific clinical evidence in renovascular hypertension, including renal safety in renal artery stenosis
- Clarification of the market situation (availability of other ACE inhibitors) and whether a genuine unmet need exists
- For pulmonary hypertension, human data beyond the preclinical studies, with attention to gas exchange in hypoxic lung disease

<!-- review:begin nz-lic-20261106-quinapril-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the market situation (reason for cancellation, availability of other ACE inhibitors) and whether a genuine unmet need exists" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-quinapril-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "reason for cancellation" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: quinapril prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f33dbbb1-1a4a-42b0-a5c5-3ac905823206) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: quinapril prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f33dbbb1-1a4a-42b0-a5c5-3ac905823206) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Quinapril 5 added as a quotation | Added a sourced section | [Arrow - Quinapril 5 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/ArrowQuinapriltab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

