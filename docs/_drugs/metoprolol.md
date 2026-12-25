---
layout: default
title: Metoprolol
parent: Model Prediction Only (L5)
nav_order: 296
drugbank_id: DB00264
evidence_level: L5
indication_count: 6
monitor_inn: "Metoprolol"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "chronic pulmonary heart disease", "trichotillomania"]
last_modified_at: 2026-12-01
description: "Metoprolol: predicted new indication Malignant hypertensive renal disease (evidence level L5). Approved use: Hypertension, acute coronary syndrome, myocardial infarction"
---

# Metoprolol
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

## Metoprolol: From Hypertension to Malignant Hypertensive Renal Disease
{: .text-alpha }

## One-Sentence Summary

Metoprolol is a beta-1 selective blocker, with a relation recorded in the knowledge graph for hypertension, acute coronary syndrome and myocardial infarction.
The TxGNN model predicts it may be effective for **malignant hypertensive renal disease**, with a very high score (0.9991).
However, **no clinical trials and no publications** directly study this disease, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Hypertension, acute coronary syndrome, myocardial infarction (relations recorded in the knowledge graph; the local licence records contain no indication text) |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (9 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 9 |
| Number of Approvals | 9 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metoprolol: "Metoprolol is a beta 1 -selective (cardioselective) adrenergic receptor blocking agent. This preferential effect is not absolute, however, and at higher plasma concentrations, metoprolol also inhibits beta 2 -adrenoreceptors, chiefly located in the bronchial and vascular musculature." ([DailyMed: Lopressor (metoprolol tartrate) prescribing information, Validus Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0283bc9d-6998-493a-824a-d4c85f704111), label version 2023-09-14; accessed 2026-11-19.) Pharmacology records show that metoprolol acts on the beta-1 and beta-2 adrenoceptors, and it is a beta-1 selective blocker. Reduced heart rate, lower cardiac output and lower renin release are the usual explanations for its blood pressure lowering effect.

Malignant hypertensive renal disease is a severe kidney complication of very high blood pressure. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. Hypertension is a relation recorded for metoprolol.

This link is weak in practice. Acute management of malignant hypertension generally relies on parenteral agents rather than oral beta-blockers. No study in the data compiled for this report tests metoprolol in this condition, so a repurposing claim is not supported.

Other predictions in the same run were also reviewed. None has a direct study of the predicted disease:

| Predicted Disease | Score | Evidence Level | Comment |
|------|------|------|------|
| Pulmonary hypertension, unclear multifactorial mechanism | 0.9991 | L5 | No studies; beta-blockers are used cautiously because they can reduce right ventricular reserve |
| Pulmonary hypertension owing to lung disease and/or hypoxia | 0.9991 | L5 | 20 publications retrieved, none addressing this disease |
| Braddock syndrome | 0.9989 | L5 | No studies; the score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence |
| Chronic pulmonary heart disease | 0.9940 | L5 | Only studies in COPD and heart failure; not the disease itself |
| Trichotillomania | 0.9905 | L5 | No studies |

## Clinical Trial Evidence

Currently no related clinical trials registered for malignant hypertensive renal disease.

<!-- review:begin nz-ct-20261224-metoprolol-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name metoprolol and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| chronic pulmonary heart disease | [NCT06825728](https://clinicaltrials.gov/study/NCT06825728) | Phase 4 | Not Yet Recruiting | 311 | 2025-02 | 2028-02 |
| chronic pulmonary heart disease | [NCT00384566](https://clinicaltrials.gov/study/NCT00384566) | Phase 4 | Withdrawn | – | 2005-06 | 2008-04 |
| chronic pulmonary heart disease | [NCT02587351](https://clinicaltrials.gov/study/NCT02587351) | Phase 3 | Terminated | 532 | 2016-05-01 | 2019-12-01 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 3 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-metoprolol-1 -->

## Literature Evidence

Currently no related literature available for malignant hypertensive renal disease.

## New Zealand Market Information

At least the following authorisations are listed, all single-ingredient products. Approved indication text is not included in the licence records.

<!-- review:begin nz-lic-20261106-metoprolol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Four further licences (Myloc CR long-acting tablets at 23.75, 47.5, 95 and 190 mg) are also valid, bringing the total to 9." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-metoprolol-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2650738 | Myloc CR | Metoprolol succinate | Tab long-acting 190 mg | Yes |
| 2650681 | Myloc CR | Metoprolol succinate | Tab long-acting 23.75 mg | Yes |
| 2650703 | Myloc CR | Metoprolol succinate | Tab long-acting 47.5 mg | Yes |
| 2650711 | Myloc CR | Metoprolol succinate | Tab long-acting 95 mg | Yes |
| 2550369 | Metoprolol IV Mylan | Metoprolol tartrate | Inj 1 mg per ml, 5 ml vial | Yes |
| 2639777 | Metoprolol IV Viatris | Metoprolol tartrate | Inj 1 mg per ml, 5 ml vial | Yes |
| 2618680 | IPCA-Metoprolol | Metoprolol tartrate | Tab 100 mg | Yes |
| 2618672 | IPCA-Metoprolol | Metoprolol tartrate | Tab 50 mg | Yes |
| 2108682 | Slow-Lopresor | Metoprolol tartrate | Tab long-acting 200 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-metoprolol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for metoprolol (listed in the United States as metoprolol succinate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Adults: In man, absorption of metoprolol is rapid and complete. Plasma levels following oral administration of conventional metoprolol tablets, however, approximate 50% of levels following intravenous administration, indicating about 50% first-pass metabolism. Metoprolol crosses the blood-brain barrier and has been reported in the CSF in a concentration 78% of the simultaneous plasma concentration. Plasma levels achieved are highly variable after oral administration." |

Source: [DailyMed: metoprolol succinate prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1806dadd-9ebb-46ee-9b86-f153e6db3b48), label version 2022-04-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-metoprolol-1 -->

<!-- review:begin nz-lsmpc-20261225-metoprolol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Slow Lopresor, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> All forms
> Disturbances of cardiac rhythm, including supraventricular and ventricular arrhythmias.

Source: [Slow Lopresor — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/l/lopresortab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2108682; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-metoprolol-1 -->

## Safety Considerations

- **Relations recorded in the knowledge graph as contraindications** (not label text): anxiety disorder, pancreatitis, liver disease, gallbladder disease, systemic lupus erythematosus, psoriasis, diabetes mellitus, diabetic ketoacidosis, hypotensive disorder, gout, hepatic encephalopathy, anuria, myasthenia gravis and phaeochromocytoma, among others.
- **Pharmacology targets**: beta-1 adrenoceptor (ADRB1) and beta-2 adrenoceptor (ADRB2).

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting trials or publications for malignant hypertensive renal disease, so the evidence level is L5. Standard acute treatment of malignant hypertension uses parenteral agents, and the high score most likely reflects the known antihypertensive use of metoprolol.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications, to allow safety screening
- Mechanism of action data
- Any clinical or observational study of metoprolol in malignant hypertensive renal disease
- Clinical review of the place of an oral beta-blocker relative to standard parenteral therapy in this setting

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Four further licences (Myloc CR long-acting tablets at 23.75, 47.5, 95 and 190 mg) are also valid, bringing the total to 9" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Lopressor (metoprolol tartrate) prescribing information, Validus Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0283bc9d-6998-493a-824a-d4c85f704111) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: metoprolol succinate prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1806dadd-9ebb-46ee-9b86-f153e6db3b48) |
| 2026-12-24 | Registered trials for the predicted indications listed (3 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Slow Lopresor added as a quotation | Added a sourced section | [Slow Lopresor — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/l/lopresortab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

