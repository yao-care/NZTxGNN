---
layout: default
title: Verapamil Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 560
evidence_level: L5
indication_count: 6
drugbank_id: DB00661
monitor_inn: "Verapamil"
predicted_indications: ["obsolete bundle branch block", "malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "periodic paralysis with transient compartment-like syndrome"]
last_modified_at: 2026-12-22
description: "Verapamil Hydrochloride: predicted new indication Obsolete bundle branch block (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Verapamil Hydrochloride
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

## Verapamil Hydrochloride: Obsolete bundle branch block
{: .text-alpha }

## One-Sentence Summary

Verapamil hydrochloride is a calcium channel blocker (class IV antiarrhythmic) that is marketed in New Zealand.
The TxGNN model predicts it may be effective for **obsolete bundle branch block**, but **no clinical trials and no publications** were found for this prediction, so it rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Obsolete bundle branch block |
| TxGNN Prediction Score | 0.9962 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Number of Authorizations | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for verapamil hydrochloride: "Essential hypertension: Verapamil exerts antihypertensive effects by decreasing systemic vascular resistance, usually without orthostatic decreases in blood pressure or reflex tachycardia; bradycardia (rate less than 50 beats/min) is uncommon (1.4%). During isometric or dynamic exercise, verapamil hydrochloride does not alter systolic cardiac function in patients with normal ventricular function." ([DailyMed: verapamil hydrochloride prescribing information, Preferred Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=af1249b0-e889-4f02-bdc2-54862de0545e), label version 2026-10-30; accessed 2026-12-21.) Based on known pharmacology, verapamil blocks L-type calcium channels and slows conduction through the atrioventricular (AV) node. That gives a general connection to cardiac conduction disorders.

That connection is weak as a rationale for treatment. Slowing conduction could worsen a conduction defect such as bundle branch block rather than improve it. The disease term is also flagged as obsolete in the disease ontology, so the high score (0.9962) is probably an artifact of the prediction model and not a real therapeutic signal. The score is a model ranking and does not show that the drug works for this condition.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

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

## Safety Considerations

Please refer to the package insert for safety information.

Because verapamil slows AV nodal conduction, any use in a patient with an existing conduction abnormality would need careful cardiac review and ECG monitoring. This is a mechanism-based concern, not label text.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting trials or publications, so it stays at evidence level L5. The expected effect of the drug (slowed conduction) points the wrong way for a conduction defect, and the disease term is obsolete.

**To proceed, the following is needed:**
- Safety data from the Medsafe package insert (warnings and contraindications), which is currently missing and blocks safety screening
- Mechanism of action data
- Clarification of which current disease term the obsolete ontology entry maps to
- Clinical or strong preclinical evidence that directly studies this condition
- A clinical review of whether the proposed use is plausible, given the conduction-slowing effect

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not currently available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: verapamil hydrochloride prescribing information, Preferred Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=af1249b0-e889-4f02-bdc2-54862de0545e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

