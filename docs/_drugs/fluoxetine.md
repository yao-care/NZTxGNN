---
layout: default
title: Fluoxetine
parent: Model Prediction Only (L5)
nav_order: 208
drugbank_id: DB00472
evidence_level: L5
indication_count: 8
monitor_inn: "Fluoxetine"
predicted_indications: ["schizoid personality disorder", "histrionic personality disorder (disease)", "schizotypal personality disorder", "paranoid personality disorder", "benign paroxysmal torticollis of infancy", "manic bipolar affective disorder", "phobic disorder", "Ohdo syndrome and variants"]
last_modified_at: 2026-12-01
description: "Fluoxetine: predicted new indication Schizoid personality disorder (evidence level L5). Approved use: Relations recorded in the knowledge graph: major depressive disorder…"
---

# Fluoxetine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Fluoxetine: From Depression and Anxiety Disorders to Schizoid Personality Disorder
{: .text-alpha }

## One-Sentence Summary

Fluoxetine is a selective serotonin reuptake inhibitor (SSRI) associated with depressive, anxiety, obsessive-compulsive and eating disorders.
The TxGNN model predicts it may be useful for **schizoid personality disorder**, but there are **0 clinical trials** and only **2 loosely related publications**, so the prediction is essentially unsupported by direct evidence.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Relations recorded in the knowledge graph: major depressive disorder, unipolar and endogenous depression, dysthymic disorder, bipolar disorder, anxiety disorder, neurotic disorder, bulimia nervosa, obsessive-compulsive disorder. The New Zealand licence records contain no indication text, so none of these is confirmed here as an approved indication. |
| Predicted New Indication | Schizoid personality disorder |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Approvals | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for fluoxetine: "Studies at clinically relevant doses in man have demonstrated that fluoxetine blocks the uptake of serotonin into human platelets. Studies in animals also suggest that fluoxetine is a much more potent uptake inhibitor of serotonin than of norepinephrine." ([DailyMed: fluoxetine prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=620ecf00-5473-4420-afd1-94b5b38e7301), label version 2026-11-12; accessed 2026-11-19.) Fluoxetine is an SSRI whose main target is the serotonin transporter (SERT), and it also shows activity at several serotonin receptors. Its use in depression and anxiety-spectrum conditions is well established.

Serotonergic modulation could plausibly help with mood, anxiety or obsessional symptoms that sometimes accompany cluster A personality disorders, which include schizoid, paranoid and schizotypal types. However, there is no disorder-specific mechanistic evidence for schizoid personality disorder itself. The high score appears to be shared across several personality disorder nodes, since three other personality disorders carry an identical score. It should be read as a model-level association, not as evidence of benefit.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

<!-- review:begin nz-ct-20261224-fluoxetine-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name fluoxetine and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| phobic disorder | [NCT00043537](https://clinicaltrials.gov/study/NCT00043537) | Phase 3 | Completed | 139 | 2001-04 | 2006-09 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-fluoxetine-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29955451](https://pubmed.ncbi.nlm.nih.gov/29955451/) | 2016 | Review | The Mental Health Clinician | General review of drug treatment in cluster A personality disorders (paranoid, schizoid, schizotypal). It describes how these patients tend to be isolated and have reduced quality of life. The abstract provided does not report fluoxetine-specific findings for schizoid personality disorder. |
| [16390895](https://pubmed.ncbi.nlm.nih.gov/16390895/) | 2006 | Cohort | American Journal of Psychiatry | Six-month outcomes and predictors of course in treated depression. It is not about schizoid personality disorder. |

Neither publication directly studies fluoxetine in schizoid personality disorder, which is why the evidence level is L5 and not higher.

<!-- review:begin nz-lic-20261106-fluoxetine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both licences are valid single-ingredient products." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluoxetine-1 -->

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2450860 | Arrow-Fluoxetine | Fluoxetine hydrochloride | Cap 20 mg | Yes |
| 2618575 | Fluox | Fluoxetine hydrochloride | Tab dispersible 20 mg, scored | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-fluoxetine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for fluoxetine (listed in the United States as fluoxetine hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Systemic bioavailability- In man, following a single, oral dose of fluoxetine 60 mg tablet, USP, the peak plasma concentration of fluoxetine and time to achieve peak plasma concentration were 49.6 ± 10.0 ng/mL, and 7.20 ± 1.41 hours, respectively (both values are mean ± SD). The capsule, tablet, and oral solution dosage forms of fluoxetine are bioequivalent. The exposure (C max, AUC) to fluoxetine was similar after administration of either 1 × 60 mg fluoxetine tablet USP or 3 × 20 mg fluoxetine tablets." |

Source: [DailyMed: Fluoxetine (fluoxetine hydrochloride) prescribing information, ScieGen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3e8912e2-2a0c-5047-e063-6294a90a7e32), label version 2025-08-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-fluoxetine-1 -->

<!-- review:begin nz-lsmpc-20261225-fluoxetine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Fluoxetine, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Fluoxetine is indicated for adults who suffer from the following conditions:
> • Depression and its associated anxiety.
> • Bulimia nervosa.
> • Obsessive-Compulsive disorder.
> • Premenstrual dysphoric disorder (PMDD) - a severe form of PMS.

Source: [Arrow - Fluoxetine — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/arrowfluoxetinetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2450860; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-fluoxetine-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for authoritative safety information.

**Knowledge-graph contraindication relations** (these come from the knowledge graph, not from label text, and need confirmation against the label):
- **Mood and psychiatric:** bipolar disorder, major affective disorder
- **Neurological and cardiovascular:** epilepsy, stroke and cerebrovascular disorders, cerebral infarction, myocardial infarction, coronary thrombosis, orthostatic hypotension, hypotensive disorder, postural orthostatic tachycardia syndrome, multiple system atrophy
- **Liver and gallbladder:** liver failure, liver disease, cirrhosis, gallbladder disease
- **Metabolic:** diabetes mellitus, hyperglycemia, diabetic ketoacidosis, hyperlipidemia, familial hyperlipidemia, hypertriglyceridemia, obesity, monogenic obesity
- **Blood:** neutropenia, agranulocytosis, blood coagulation disease
- **Other:** benign prostatic hyperplasia, female breast carcinoma

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone. There are no registered trials and no published study of fluoxetine in schizoid personality disorder. The linked literature is a general cluster A review and an unrelated depression outcome study.

**To proceed, the following is needed:**
- Disorder-specific clinical evidence, such as controlled studies of fluoxetine in schizoid personality disorder
- A review of the Medsafe package insert for warnings and contraindications
- Mechanism-of-action data to support a disorder-specific rationale
- Confirmation of the approved indications on the two New Zealand licences

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both licences are valid single-ingredient products" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: fluoxetine prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=620ecf00-5473-4420-afd1-94b5b38e7301) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Fluoxetine (fluoxetine hydrochloride) prescribing information, ScieGen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3e8912e2-2a0c-5047-e063-6294a90a7e32) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Fluoxetine added as a quotation | Added a sourced section | [Arrow - Fluoxetine — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/arrowfluoxetinetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

