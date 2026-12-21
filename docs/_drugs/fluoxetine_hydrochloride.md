---
layout: default
title: Fluoxetine Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 243
evidence_level: L5
indication_count: 8
drugbank_id: DB00472
monitor_inn: "Fluoxetine"
predicted_indications: ["schizoid personality disorder", "histrionic personality disorder (disease)", "schizotypal personality disorder", "paranoid personality disorder", "benign paroxysmal torticollis of infancy", "manic bipolar affective disorder", "phobic disorder", "Ohdo syndrome and variants"]
last_modified_at: 2026-12-22
description: "Fluoxetine Hydrochloride: predicted new indication Schizoid personality disorder (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Fluoxetine Hydrochloride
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

## Fluoxetine Hydrochloride: Schizoid personality disorder
{: .text-alpha }

## One-Sentence Summary

Fluoxetine is a selective serotonin reuptake inhibitor (SSRI) antidepressant.
The TxGNN model predicts it may be effective for **schizoid personality disorder**.
No clinical trials were found, and none of the **2 publications** retrieved reports a study of fluoxetine in this disorder, so this remains a model prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Schizoid personality disorder |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for fluoxetine hydrochloride: "Although the exact mechanism of fluoxetine is unknown, it is presumed to be linked to its inhibition of CNS neuronal uptake of serotonin." ([DailyMed: fluoxetine prescribing information, Unit Dose Solutions, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6239d247-c1f6-0a6f-e063-6394a90a4b91), label version 2026-12-09; accessed 2026-12-21.) Based on general pharmacology, fluoxetine blocks the reuptake of serotonin, which increases serotonin signalling in the brain.

The link to schizoid personality disorder is weak. The disorder is mainly defined by a long-standing detachment from social relationships and a narrow range of emotional expression. The compiled data do not show that increasing serotonin signalling improves these core features. Fluoxetine might plausibly help accompanying problems such as low mood or anxiety, but that would not amount to treating the personality disorder itself.

Some related evidence exists for other personality disorders. A 1991 open-label, 12-week trial in 22 patients with borderline and/or schizotypal personality disorder reported less self-injury and lower symptom scores ([PMID 1853957](https://pubmed.ncbi.nlm.nih.gov/1853957/)). It had no blinding and did not study schizoid personality disorder, so its results cannot be assumed to apply.

The model also gives the same score to schizoid, histrionic, schizotypal and paranoid personality disorders. The score therefore does not single out schizoid personality disorder.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29955451](https://pubmed.ncbi.nlm.nih.gov/29955451/) | 2016 | Review | The Mental Health Clinician | Reviews drug treatment of cluster A personality disorders, including schizoid. The available summary excerpt reports no result for fluoxetine. |
| [16390895](https://pubmed.ncbi.nlm.nih.gov/16390895/) | 2006 | Cohort study | The American Journal of Psychiatry | Followed the 6-month course of treated depression and its predictors. The available summary does not mention schizoid personality disorder. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2450860 | Arrow-Fluoxetine | Fluoxetine hydrochloride | Cap 20 mg | Yes |
| 2618575 | Fluox | Fluoxetine hydrochloride | Tab dispersible 20 mg, scored | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Fluoxetine is marketed in New Zealand as single-ingredient oral products, in these forms:

- 20 mg capsule
- 20 mg scored dispersible tablet

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but no trial or study shows that fluoxetine helps schizoid personality disorder. A high model score alone is not enough to support clinical use for this purpose.

**To proceed, the following is needed:**
- A full-text check of the 2016 cluster A review for any data on fluoxetine or other SSRIs in schizoid personality disorder
- A targeted literature and trial registry search for serotonergic drugs in this disorder
- Detailed mechanism of action data, and a clear hypothesis for which symptoms fluoxetine would improve
- Medsafe package insert warnings and contraindications, which are required before safety screening
- Drug interaction data, as none was retrieved (this does not mean there are no interactions)

**A better-supported lead for separate evaluation:** among the other predictions, phobic disorder (score 0.9963) has direct research on fluoxetine, particularly in social phobia. This includes a completed Phase 3 trial ([NCT00043537](https://clinicaltrials.gov/study/NCT00043537)) and a randomised placebo-controlled trial ([PMID 14622081](https://pubmed.ncbi.nlm.nih.gov/14622081/)). Their results need to be appraised before any conclusion about benefit.

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data was not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: fluoxetine prescribing information, Unit Dose Solutions, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6239d247-c1f6-0a6f-e063-6394a90a4b91) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

