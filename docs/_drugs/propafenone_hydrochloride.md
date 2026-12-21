---
layout: default
title: Propafenone Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 459
evidence_level: L5
indication_count: 6
drugbank_id: DB01182
monitor_inn: "Propafenone"
predicted_indications: ["manic bipolar affective disorder", "periodic paralysis with transient compartment-like syndrome", "Prinzmetal angina", "arrhythmogenic right ventricular cardiomyopathy", "nephrogenic syndrome of inappropriate antidiuresis", "trichotillomania"]
last_modified_at: 2026-12-22
description: "Propafenone Hydrochloride: predicted new indication Manic bipolar affective disorder (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Propafenone Hydrochloride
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

## Propafenone Hydrochloride: Manic bipolar affective disorder
{: .text-alpha }

## One-Sentence Summary

Propafenone hydrochloride is a class 1C antiarrhythmic (sodium channel blocker with weak beta-blocking activity).
The TxGNN model predicts **manic bipolar affective disorder** with a score of **0.9980**, but the data compiled for this report contain **no clinical trials** and **3 publications**, all of which describe mania or psychiatric toxicity as an adverse event or interaction rather than a benefit.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Manic bipolar affective disorder |
| TxGNN Prediction Score | 0.9980 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for propafenone hydrochloride: "Propafenone is a Class 1C antiarrhythmic drug with local anesthetic effects, and a direct stabilizing action on myocardial membranes. The electrophysiological effect of propafenone manifests itself in a reduction of upstroke velocity (Phase 0) of the monophasic action potential." ([DailyMed: propafenone hydrochloride prescribing information, Northstar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2ecd6452-ccc3-493f-9a4a-69f0fbf67a42), label version 2026-06-04; accessed 2026-12-21.) Propafenone is generally known as a class 1C sodium channel blocker with weak beta-blocking activity.

The prediction does not hold up on closer reading. The three publications linked to this disease describe a case of mania *caused* by propafenone (1985), a psychosis arising from a venlafaxine–propafenone interaction (2001), and a review of harmful interactions between antipsychotics and cardiovascular drugs (2020). The interaction case is likely explained by CYP2D6 inhibition raising the level of the co-administered drug. None shows a therapeutic benefit in mania. The high score therefore appears to reflect a safety signal or statistical association rather than treatment potential, and using propafenone to treat mania is not supported and could be harmful.

Because no cited study examines propafenone as a treatment for this disease, the evidence level is L5 (model prediction only).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2579063](https://pubmed.ncbi.nlm.nih.gov/2579063/) | 1985 | Case report | J Clin Psychiatry | Mania occurring secondary to propafenone; authors suggest possible affective side effects |
| [11949740](https://pubmed.ncbi.nlm.nih.gov/11949740/) | 2001 | Case report | Int J Psychiatry Med | Organic psychosis in a bipolar patient due to a venlafaxine–propafenone interaction |
| [32124390](https://pubmed.ncbi.nlm.nih.gov/32124390/) | 2020 | Review | Pharmacol Rep | Harmful interactions between antipsychotics and cardiovascular medications in patients with comorbid bipolar disorder or schizophrenia |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2534339 | Rytmonorm | Propafenone hydrochloride | Tab 150 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

The literature compiled for this report does flag specific concerns: propafenone-associated mania, and psychiatric toxicity when combined with other drugs such as venlafaxine.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score. The available publications report mania as an adverse effect of propafenone, not as a treatment benefit, so the direction of effect is the opposite of what the prediction implies.

**To proceed, the following is needed:**
- Mechanism of action data to assess any plausible link to mania
- Package insert warnings and contraindications from Medsafe
- Any controlled evidence of benefit in mania, which does not currently exist in the compiled data
- A review of the safety signal (mania, psychiatric toxicity from interactions) before any further consideration

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: propafenone hydrochloride prescribing information, Northstar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2ecd6452-ccc3-493f-9a4a-69f0fbf67a42) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

