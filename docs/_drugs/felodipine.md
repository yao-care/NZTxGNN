---
layout: default
title: Felodipine
parent: Model Prediction Only (L5)
nav_order: 195
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "FELODIPINE"
predicted_indications: ["pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "malignant hypertensive renal disease", "Braddock syndrome", "chronic pulmonary heart disease"]
description: "Felodipine: predicted new indication Pulmonary hypertension with unclear multifactorial mechanism (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Felodipine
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

## Felodipine: Pulmonary hypertension with unclear multifactorial mechanism
{: .text-alpha }

## One-Sentence Summary

Felodipine is a calcium channel blocker originally used to treat hypertension.
The TxGNN model's top-ranked prediction is **pulmonary hypertension with unclear multifactorial mechanism**, but **no clinical trials and no publications** support this specific indication. The strongest evidence in the data compiled for this report is for a lower-ranked prediction, **Prinzmetal angina**, supported by several small, older human studies.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pulmonary hypertension with unclear multifactorial mechanism |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for felodipine: "Felodipine is a member of the dihydropyridine class of calcium channel antagonists (calcium channel blockers). It reversibly competes with nitrendipine and/or other calcium channel blockers for dihydropyridine binding sites, blocks voltage-dependent Ca ++ currents in vascular smooth muscle and cultured rabbit atrial cells, and blocks potassium-induced contracture of the rat portal vein." ([DailyMed: Felopdipine (felodipine) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=129c48eb-29f2-462b-ad8a-b3bf1b193115), label version 2024-08-07; accessed 2026-11-20.) Based on known information, felodipine is a dihydropyridine L-type calcium channel blocker. It relaxes vascular smooth muscle, and its efficacy in hypertension is established.

Pulmonary hypertension also involves increased vascular tone, so vasodilation is biologically plausible. However, calcium channel blockers help only a small vasoreactive subset of pulmonary arterial hypertension patients. The multifactorial group is heterogeneous, so the high score (0.9991) is a TxGNN model (deep learning) prediction and not proof of benefit.

Other predictions for this drug fall into three groups:
- **Extensions of the existing indication:** malignant hypertensive renal disease and malignant renovascular hypertension. Blood pressure lowering is relevant, but both are largely extensions of the original indication, and their management usually relies on rapid-acting parenteral agents.
- **Indirect or limited evidence:** pulmonary hypertension owing to lung disease/hypoxia (preclinical tissue-level hypoxia studies only) and chronic pulmonary heart disease (small short-term hemodynamic studies).
- **Best-supported:** Prinzmetal angina. It is driven by coronary vasospasm, for which calcium channel blockers are established first-line therapy. This is class-consistent use rather than a novel repurposing signal.
- **No plausible link:** Braddock syndrome, with no mechanistic link established from the supplied data.

## Clinical Trial Evidence

Currently no related clinical trials registered for the top-ranked prediction or for any of the other six predicted indications.

## Literature Evidence

For the top-ranked indication (pulmonary hypertension, multifactorial) and for malignant hypertensive renal disease, malignant renovascular hypertension and Braddock syndrome, currently no related literature is available.

The two predictions with literature are summarised below.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [1746458](https://pubmed.ncbi.nlm.nih.gov/1746458/) | 1991 | Comparative clinical study | Am J Cardiol | Once-daily felodipine (10 and 20 mg) compared with nifedipine 20 mg four times daily in 30 patients with Prinzmetal's angina |
| [8013514](https://pubmed.ncbi.nlm.nih.gov/8013514/) | 1994 | Clinical study | Eur Heart J | Extended-release felodipine 20 mg once daily tested against ergonovine-induced ischaemia in 14 patients with variant angina |
| [2909138](https://pubmed.ncbi.nlm.nih.gov/2909138/) | 1989 | Clinical study | Am J Cardiol | Effect of felodipine on hyperventilation-induced ischaemic attacks in variant angina (no abstract available) |
| [7744087](https://pubmed.ncbi.nlm.nih.gov/7744087/) | 1995 | Randomized double-blind crossover trial | Eur Heart J | Felodipine ER 10 mg vs nifedipine SR vs placebo in 43 patients with stable exercise-induced angina; felodipine improved exercise duration by 66 s (stable angina, not Prinzmetal) |
| [14689111](https://pubmed.ncbi.nlm.nih.gov/14689111/) | 2003 | Review | Herz | Overview of differential use of calcium antagonists |
| [7728649](https://pubmed.ncbi.nlm.nih.gov/7728649/) | 1995 | Review | Can J Cardiol | Role of calcium channel blockers in angina, focusing on felodipine; first-choice drugs in Prinzmetal's angina |

**Chronic pulmonary heart disease (score 0.9919, evidence level L3)**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2838319](https://pubmed.ncbi.nlm.nih.gov/2838319/) | 1988 | Clinical hemodynamic study | Eur Respir J | In 11 patients with severe COPD, felodipine infusion reduced pulmonary vascular resistance by 18% and systemic vascular resistance by 33%, and increased cardiac output and ventricular ejection fractions |
| [2487551](https://pubmed.ncbi.nlm.nih.gov/2487551/) | 1989 | Clinical hemodynamic study | Cardiovasc Drugs Ther | Acute effects of felodipine on central hemodynamics and regional blood flow in 10 patients with severe heart failure (indirect relevance) |
| [3154329](https://pubmed.ncbi.nlm.nih.gov/3154329/) | 1988 | Review | Cardiovasc Drugs Ther | Use and comparative efficacy of calcium antagonists in hypertension and arrhythmias |

For pulmonary hypertension owing to lung disease/hypoxia, nine retrieved publications are all preclinical (for example PMIDs 8160846, 8584414, 9431863). They address tissue-level hypoxia or reoxygenation injury, not pulmonary hypertension, so they are not listed individually.

<!-- review:begin nz-lic-20261106-felodipine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All three authorizations are valid, so felodipine is currently marketed in New Zealand." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-felodipine-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2041499 | Felo 10 ER | Felodipine | Tab long-acting 10 mg | Yes |
| 353760 | Plendil ER | Felodipine | Tab long-acting 2.5 mg | Yes |
| 2041510 | Felo 5 ER | Felodipine | Tab long-acting 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-felodipine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for felodipine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "and Metabolism Following oral administration, felodipine is almost completely absorbed and undergoes extensive first-pass metabolism. The systemic bioavailability of felodipine is approximately 20%. Mean peak concentrations following the administration of felodipine extended-release tablets, USP are reached in 2.5 to 5 hours. Both peak plasma concentration and the area under the plasma concentration time curve (AUC) increase linearly with doses up to 20 mg." |

Source: [DailyMed: felodipine prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b27a13d4-c068-43c8-b654-b8b3276e468a), label version 2024-12-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-felodipine-1 -->

<!-- review:begin nz-lsmpc-20261225-felodipine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Felo 10 ER, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

>  Hypertension
>  Chronic, stable angina pectoris. Felo ER may be used alone or in combination with other anti-anginal medication.

Source: [Felo 10 ER — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/felotab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2041499; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-felodipine-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for safety information.

- **Knowledge-graph contraindications (not label text):** associations with these conditions include kidney disease, liver disease, gallbladder disease, angioedema (several forms), neutropenia/agranulocytosis, aortic stenosis, hypotensive disorder, hypertrophic cardiomyopathy, renal artery obstruction, myocardial infarction, coronary artery disease and atherosclerosis. These must be verified against the official label.
- **Drug interactions:** 100 interactions were found. The sample reviewed lists one **Major** interaction, with **dolasetron**. The other listed interactions are Moderate, including corticosteroids (hydrocortisone, dexamethasone, betamethasone, budesonide, triamcinolone), bupropion, aprepitant, morphine, acetylsalicylic acid, cimetidine, clarithromycin, SGLT2 inhibitors (canagliflozin, dapagliflozin, empagliflozin), calcium salts and magnesium sulfate.
- **Indication-specific concerns:** systemic vasodilators can worsen ventilation-perfusion matching in hypoxic lung disease. Safety in severe heart failure and hypoxic lung disease needs careful evaluation.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top-ranked pulmonary hypertension prediction rests on model score alone (L5), with no trials or literature.

<!-- review:begin nz-lic-20261106-felodipine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The top-ranked pulmonary hypertension prediction rests on model score alone (L5), with no trials or literature. Felodipine's market authorizations in New Zealand are all valid (3 of 3)." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-felodipine-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- A targeted literature review of calcium channel blockers in vasoreactive pulmonary arterial hypertension
- A decision on whether Prinzmetal angina warrants further work, given the availability of other calcium channel blockers

<!-- review:begin nz-lic-20261106-felodipine-3 -->

> **Review correction (2026-11-06)**: Originally stated: "A decision on whether Prinzmetal angina warrants further work, given the cancelled market status and the availability of other calcium channel blockers" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-felodipine-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All three authorizations are valid, so felodipine is currently marketed in New Zealand" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Felodipine's market authorizations in New Zealand are all valid (3 of 3)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "cancelled market status and the" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Felopdipine (felodipine) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=129c48eb-29f2-462b-ad8a-b3bf1b193115) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: felodipine prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b27a13d4-c068-43c8-b654-b8b3276e468a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Felo 10 ER added as a quotation | Added a sourced section | [Felo 10 ER — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/felotab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

