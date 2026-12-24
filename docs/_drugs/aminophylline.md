---
layout: default
title: Aminophylline
parent: Model Prediction Only (L5)
nav_order: 33
evidence_level: L5
indication_count: 9
monitor_inn: "AMINOPHYLLINE"
predicted_indications: ["migraine disorder", "migraine with brainstem aura", "atrophoderma vermiculata", "ulerythema ophryogenesis", "Prinzmetal angina", "pulmonary hypertension", "sciatic neuropathy", "hyperthyroidism", "kyphoscoliotic heart disease"]
last_modified_at: 2026-11-19
description: "Aminophylline: predicted new indication migraine disorder (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Aminophylline
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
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

## Aminophylline: adenosine antagonist and phosphodiesterase inhibitor → migraine disorder
{: .text-alpha }

## One-Sentence Summary

Aminophylline is a methylxanthine drug that blocks adenosine receptors and inhibits phosphodiesterase.
The TxGNN model predicts it may be effective for **migraine disorder**.
Support is limited: **no clinical trials** and **4 publications** (one review, two case reports and one historical review), and none is a controlled study.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | migraine disorder |
| TxGNN Prediction Score | 0.9988 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for aminophylline: "Theophylline has two distinct actions in the airways of patients with reversible obstruction; smooth muscle relaxation (i.e., bronchodilation) and suppression of the response of the airways to stimuli (i.e., nonbronchodilator prophylactic effects)." ([DailyMed: aminophylline prescribing information, Medical Purchasing Solutions, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52bbc6cd-4baf-7859-e063-6394a90ac87d), label version 2026-05-26; accessed 2026-11-19.) Based on known pharmacology, aminophylline is a nonselective adenosine receptor antagonist and phosphodiesterase inhibitor.

Migraine may be driven in part by impaired brain energy metabolism and high adenosine levels, and adenosine signalling has been linked to trigeminovascular activation and cerebral vasodilation. A 2023 review (PMID 38059379) discusses aminophylline in pain and migraine, noting its use in post-dural headache. A case report (PMID 34308528) describes a hemiplegic migraine episode after regadenoson, an adenosine agonist. This supports the plausibility of adenosine antagonism as a countermeasure.

However, none of the cited studies tests aminophylline as a treatment in patients with migraine in a controlled way. The link therefore remains a hypothesis, and the evidence level is capped at L5.

## Clinical Trial Evidence

Currently no related clinical trials registered.

<!-- review:begin nz-ct-20261224-aminophylline-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name aminophylline and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| pulmonary hypertension | [NCT01530464](https://clinicaltrials.gov/study/NCT01530464) | Phase 1 | Completed | 18 | 2012-02 | 2012-04 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-aminophylline-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38059379](https://pubmed.ncbi.nlm.nih.gov/38059379/) | 2023 | Review | Pain Management | Proposes that migraine involves impaired brain energy metabolism and high adenosine; discusses aminophylline as an adenosine antagonist for pain, especially post-dural headache |
| [34308528](https://pubmed.ncbi.nlm.nih.gov/34308528/) | 2022 | Case report | J Nucl Cardiol | Hemiplegic migraine episode triggered by the adenosine agonist regadenoson; methylxanthines such as aminophylline can reverse its adverse effects |
| [7728647](https://pubmed.ncbi.nlm.nih.gov/7728647/) | 1995 | Case report | Can J Cardiol | Patient with chest pain attributed to excessive adenosine effect ("myocardial migraine") |
| [14168418](https://pubmed.ncbi.nlm.nih.gov/14168418/) | 1964 | Review | Aggiornamenti Clinicoterapeutici | Historical review of headaches; no abstract available |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 333956 | DBL Aminophylline | Aminophylline | Inj 25 mg per ml, 10 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-aminophylline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for aminophylline. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Once theophylline enters the systemic circulation, about 40% is bound to plasma protein, primarily albumin. Unbound theophylline distributes throughout body water, but distributes poorly into body fat." |
| Metabolism | "In adults and children beyond one year of age, approximately 90% of the dose is metabolized in the liver. Biotransformation takes place through demethylation to 1-methylxanthine and 3-methylxanthine and hydroxylation to 1,3-dimethyluric acid." |
| Excretion | "In neonates, approximately 50% of the theophylline dose is excreted unchanged in the urine. Beyond the first three months of life, approximately 10% of the theophylline dose is excreted unchanged in the urine." |

Source: [DailyMed: aminophylline prescribing information, Medical Purchasing Solutions, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52bbc6cd-4baf-7859-e063-6394a90ac87d), label version 2026-05-26; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-aminophylline-1 -->

## Safety Considerations

- **Drug Interactions**: The data compiled for this report list 100 interactions. Among those shown, the major-severity one is **bupropion**. Moderate-severity interactions include:
  - H2 blockers: famotidine, ranitidine, cimetidine, nizatidine
  - Corticosteroids: hydrocortisone, dexamethasone, betamethasone, triamcinolone, budesonide
  - Antibiotics: doxycycline, tetracycline, minocycline, clarithromycin
  - Bowel preparations: sodium sulfate, polyethylene glycol, picosulfuric acid
  - Others: obeticholic acid, metreleptin

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The model score is very high, but no clinical trial or controlled study of aminophylline in migraine exists. The only support is a review, case reports and a mechanistic argument. The drug also has a large interaction burden.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data
- Controlled or at least observational clinical data on aminophylline in migraine, such as post-dural headache cohorts
- An interaction management plan given the 100 recorded interactions, including bupropion

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: aminophylline prescribing information, Medical Purchasing Solutions, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52bbc6cd-4baf-7859-e063-6394a90ac87d) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: aminophylline prescribing information, Medical Purchasing Solutions, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52bbc6cd-4baf-7859-e063-6394a90ac87d) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

