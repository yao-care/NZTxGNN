---
layout: default
title: Propranolol
parent: Model Prediction Only (L5)
nav_order: 390
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "PROPRANOLOL"
predicted_indications: ["distal myopathy, Tateyama type", "congenital myopathy with excess of thin filaments", "chondroma", "cirrhotic cardiomyopathy"]
description: "Propranolol: predicted new indication Distal myopathy, Tateyama type (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Propranolol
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

## Propranolol: Distal myopathy, Tateyama type
{: .text-alpha }

## One-Sentence Summary

Propranolol is a non-selective beta-blocker, originally used for hypertension, atrial fibrillation, hypertrophic cardiomyopathy and infantile hemangioma.
The TxGNN model predicts it may be effective for **distal myopathy, Tateyama type**, but there are **0 clinical trials** and **0 publications** supporting this prediction, so it is a model-only signal.
The data compiled for this report contain more supportive literature for two other predicted indications, cirrhotic cardiomyopathy and cardiomyopathy, which are discussed below.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Distal myopathy, Tateyama type |
| TxGNN Prediction Score | 0.9940 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

**Other predictions in the top 6 (for context):**

| Rank | Predicted Indication | Score | Evidence Level | Recommendation |
|------|------|------|------|------|
| 1 | Distal myopathy, Tateyama type | 0.9940 | L5 | Hold |
| 2 | Congenital myopathy with excess of thin filaments | 0.9930 | L5 | Hold |
| 4 | Chondroma | 0.9914 | L5 | Hold |
| 5 | Cirrhotic cardiomyopathy | 0.9912 | L5 | Research Question |
| 6 | Cardiomyopathy | 0.9912 | L5 | Research Question |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for propranolol: "The mechanism of the antihypertensive effect of propranolol has not been established. Among the factors that may be involved in contributing to the antihypertensive action include: decreased cardiac output, inhibition of renin release by the kidneys, and diminution of tonic sympathetic nerve outflow from vasomotor centers in the brain." ([DailyMed: Propranolol Hydrochloride Er (propranolol hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5415904b-90da-48e8-9f9e-f86749aa129c), label version 2026-08-27; accessed 2026-11-19.) Based on known information, propranolol is a non-selective beta-adrenergic blocker. Its efficacy in hypertension and hypertrophic cardiomyopathy is established, but a mechanistic link to a rare distal myopathy is not supported.

For the top-ranked prediction, **distal myopathy, Tateyama type** (score 0.9940), no plausible link between beta-adrenergic blockade and this rare condition can be drawn from the supplied data. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. Note also that the knowledge graph lists myopathy and muscular disease among propranolol's contraindication-type associations, which points in the opposite direction. The same applies to the second-ranked prediction, congenital myopathy with excess of thin filaments (score 0.9930).

The cardiac predictions are more plausible. Hypertrophic cardiomyopathy is already an original indication, so the broader **cardiomyopathy** prediction is mechanistically consistent (lower heart rate and contractility, reduced arrhythmia burden, improved diastolic filling). It adds limited repurposing novelty beyond that subtype. **Cirrhotic cardiomyopathy** has a possible link through the effect of beta-blockade on QT prolongation, but other studies raise safety concerns for non-selective beta-blockers in advanced cirrhosis.

---

## Clinical Trial Evidence

Currently no related clinical trials registered for distal myopathy, Tateyama type, nor for any of the other top-6 predicted indications.

---

## Literature Evidence

No literature is available for the top-ranked prediction (distal myopathy, Tateyama type). The most relevant literature for the two predictions that have publications is shown below. Study designs for several entries could not be verified from titles and abstracts alone.

**Cirrhotic cardiomyopathy**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38738176](https://pubmed.ncbi.nlm.nih.gov/38738176/) | 2024 | Clinical study (design not verified) | Front Pharmacol | Examines whether propranolol corrects prolonged QT intervals in patients with cirrhosis |
| [35763518](https://pubmed.ncbi.nlm.nih.gov/35763518/) | 2022 | Clinical study (design not verified) | PLoS One | Real-time propranolol infusion and cardiac function across cirrhosis severity; blunted cardiovascular effects of beta-blockers |
| [32446716](https://pubmed.ncbi.nlm.nih.gov/32446716/) | 2020 | Clinical study (design not verified) | J Hepatol | Safety of non-selective beta-blockers questioned in refractory ascites; effects on cardiac function and renal perfusion |

**Cardiomyopathy (mainly hypertrophic cardiomyopathy)**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [6686544](https://pubmed.ncbi.nlm.nih.gov/6686544/) | 1983 | Clinical physiology study | Eur Heart J | Effects of propranolol and verapamil on diastolic stiffness in hypertrophic cardiomyopathy |
| [7200796](https://pubmed.ncbi.nlm.nih.gov/7200796/) | 1982 | Clinical haemodynamic study | Br Heart J | Nifedipine plus propranolol appeared superior to nifedipine alone in 12 patients with hypertrophic obstructive cardiomyopathy |
| [1611637](https://pubmed.ncbi.nlm.nih.gov/1611637/) | 1992 | Crossover clinical study | Cardiology | Propranolol and disopyramide effects on left ventricular function at rest and exercise in 19 patients |
| [3673167](https://pubmed.ncbi.nlm.nih.gov/3673167/) | 1987 | Clinical study | Z Kardiol | Nifedipine plus propranolol in 15 patients over 6 to 24 months; treatment stopped in five due to deterioration or side effects |
| [7191199](https://pubmed.ncbi.nlm.nih.gov/7191199/) | 1980 | Clinical study | Am J Cardiol | Propranolol and arrhythmia in hypertrophic cardiomyopathy |
| [28431779](https://pubmed.ncbi.nlm.nih.gov/28431779/) | 2017 | Drug monograph | Profiles Drug Subst Excip Relat Methodol | General propranolol profile; lists hypertrophic cardiomyopathy among uses |

Other retrieved entries (for example SarcTrack and the RIα subunit paper) are indirect or preclinical and are not summarised here.

---

## New Zealand Market Information

Approved indication text is not available for these licences.

<!-- review:begin nz-lic-20261106-propranolol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All five licences are valid; propranolol is marketed in this country with 5 valid licences of 5. Approved indication text is not available for these licences." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-propranolol-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2734214 | Propranolol LA Lupin | Propranolol | Cap long-acting 160 mg | Yes |
| 326070 | Cardinol LA | Propranolol | Cap long-acting 160 mg | Yes |
| 2401894 | Roxane-Propranolol | Propranolol | Oral liq 4 mg per ml | Yes |
| 2681080 | Hikma-Propranolol | Propranolol | Oral liq 4 mg per ml | Yes |
| 2611414 | Drofate | Propranolol | Tab 10 mg | Yes |
| 2618664 | IPCA-Propranolol | Propranolol | Tab 40 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-propranolol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for propranolol (listed in the United States as propranolol hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Approximately 90% of circulating propranolol is bound to plasma proteins (albumin and alpha-1-acid glycoprotein). The binding is enantiomer-selective." |
| Metabolism and Elimination | "Propranolol is extensively metabolized with most metabolites appearing in the urine. Propranolol is metabolized through three primary routes: aromatic hydroxylation (mainly 4-hydroxylation), N-dealkylation followed by further side-chain oxidation, and direct glucuronidation." |

Source: [DailyMed: propranolol hydrochloride prescribing information, Golden State Medical Supply, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5affa0ea-db84-86fd-e063-6294a90a4d16), label version 2026-09-08; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-propranolol-1 -->

<!-- review:begin nz-lsmpc-20261225-propranolol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Drofate, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Management of angina pectoris.
> • Long term prophylaxis after recovery from acute myocardial infarction.

Source: [Drofate — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/drofatetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2611414; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-propranolol-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available. Please refer to the package insert for safety information.

- **Knowledge-graph contraindication associations** (not label text): bronchitis, anxiety and neurotic disorders, kidney disease, liver disease, pancreatitis, gallbladder disease, systemic lupus erythematosus, **myopathy, muscular disease and skeletal muscle disease**, familial periodic paralysis, diabetes mellitus and diabetic ketoacidosis, gout, hyperparathyroidism, hepatic coma and encephalopathy, anuria, myasthenia gravis, and others. The muscle-disease associations are directly relevant to the top-ranked myopathy predictions.
- **Drug interactions** (100 recorded; examples shown):
  - Major: epinephrine
  - Moderate: hydrocortisone, dexamethasone, betamethasone, triamcinolone, budesonide, morphine, bupropion, atropine, hyoscyamine, methscopolamine, canagliflozin, chlorpropamide, cimetidine, lorcaserin, calcium acetate and calcium phosphate
  - Minor: aspirin, ascorbic acid, magnesium oxide
- **Cirrhosis-specific concern**: Published studies report impaired circulatory and renal function with non-selective beta-blockers in refractory ascites.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top-ranked prediction (distal myopathy, Tateyama type) rests on a model score alone (L5), with no trials, no literature and no plausible mechanism. The knowledge graph also associates propranolol with myopathy contraindications. The only predictions with some supporting literature, cirrhotic cardiomyopathy and cardiomyopathy (both L4), are best treated as research questions. The latter largely overlaps with an existing indication.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data (for example from DrugBank)
- For cirrhotic cardiomyopathy: verification of the study designs for PMIDs 38738176, 35763518 and 32446716, and a safety assessment in advanced cirrhosis
- For the myopathy predictions: any biological rationale or case evidence, and review of the muscle-disease contraindication associations
- Clarification of the regulatory pathway

<!-- review:begin nz-lic-20261106-propranolol-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory pathway, since propranolol is marketed in New Zealand with 5 valid licences of 5" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-propranolol-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All five licences are valid; propranolol is marketed in this country with 5 valid licences of 5" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since propranolol is marketed in New Zealand with 5 valid licences of 5" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Propranolol Hydrochloride Er (propranolol hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5415904b-90da-48e8-9f9e-f86749aa129c) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism and Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: propranolol hydrochloride prescribing information, Golden State Medical Supply, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5affa0ea-db84-86fd-e063-6294a90a4d16) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Drofate added as a quotation | Added a sourced section | [Drofate — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/drofatetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

