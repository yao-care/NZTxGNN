---
layout: default
title: Mirtazapine
parent: Model Prediction Only (L5)
nav_order: 304
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "MIRTAZAPINE"
predicted_indications: ["Ohdo syndrome and variants", "blepharophimosis - intellectual disability syndrome, Ohdo type", "benign paroxysmal torticollis of infancy"]
description: "Mirtazapine: predicted new indication Ohdo syndrome and variants (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Mirtazapine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Mirtazapine: Ohdo syndrome and variants
{: .text-alpha }

## One-Sentence Summary

Mirtazapine is an antidepressant, originally used for unipolar depression, major depressive disorder and anxiety disorder.
The TxGNN model predicts it may be effective for **Ohdo syndrome and variants**,
but **no clinical trials and no publications** currently support this direction, so it is a model prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Ohdo syndrome and variants |
| TxGNN Prediction Score | 0.9942 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for mirtazapine: "The mechanism of action of mirtazapine for the treatment of major depressive disorder, is unclear. However, its efficacy could be mediated through its activity as an antagonist at central presynaptic α 2 -adrenergic inhibitory autoreceptors and heteroreceptors and enhancing central noradrenergic and serotonergic activity." ([DailyMed: Remeronsoltab (mirtazapine) prescribing information, Organon LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98ad1917-a094-44f5-a28f-a64a8cfcd887), label version 2025-08-06; accessed 2026-11-19.) Based on general knowledge, mirtazapine is an antidepressant whose efficacy in depression and anxiety is established. However, the data compiled for this report do not show a mechanistic link to Ohdo syndrome.

Ohdo syndrome is a rare genetic disorder (KAT6B-related) with neurodevelopmental features. No plausible pharmacological rationale linking mirtazapine to its underlying pathology is evident from the available data. The very high TxGNN score (0.9942) reflects a model prediction without clinical corroboration.

Two other predictions show the same pattern:
- **Blepharophimosis - intellectual disability syndrome, Ohdo type** (score 0.9911): likely driven by overlap with the Ohdo syndrome entry, so it is not an independent signal. Any symptomatic benefit (for example for sleep or mood) would be speculative and would not address the underlying disease.
- **Benign paroxysmal torticollis of infancy** (score 0.9911): a self-limiting episodic movement disorder of infancy. Mirtazapine is not established for paediatric use, which is a further concern.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2678802 | Noumed | Mirtazapine | Tab 30 mg | Yes |
| 2678810 | Noumed | Mirtazapine | Tab 45 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-mirtazapine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mirtazapine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Mirtazapine has an absolute bioavailability of about 50% following oral administration. Peak plasma concentrations of mirtazapine are reached within about 2 hours post dose." |
| Distribution | "Mirtazapine is approximately 85% bound to plasma proteins over a concentration range of 0.01 to 10 mcg/mL." |
| Elimination | "Mirtazapine has a half-life of about 20 to 40 hours following oral administration of mirtazapine tablets." |
| Metabolism | "Mirtazapine is extensively metabolized after oral administration. Major pathways of bio-transformation are demethylation and hydroxylation followed by glucuronide conjugation." |
| Excretion | "Mirtazapine and its metabolites are eliminated predominantly (75%) via urine with 15% in feces." |

Source: [DailyMed: mirtazapine prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b4b9b66e-87a1-4dbb-9eaf-71221bcb2265), label version 2026-10-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mirtazapine-1 -->

## Safety Considerations

- **Contraindications / disease associations (knowledge graph, not label text)**: The knowledge graph links mirtazapine to the following conditions as contraindications:
  - Neurological and psychiatric: epilepsy, manic bipolar affective disorder, drug-induced akathisia, serotonin syndrome
  - Blood pressure and autonomic: orthostatic hypotension, hypotensive disorder, postural orthostatic tachycardia syndrome, multiple system atrophy
  - Cardiovascular and cerebrovascular: myocardial infarction, coronary thrombosis, stroke, cerebrovascular disorder, cerebral infarction, susceptibility to ischemic stroke
  - Haematological: neutropenia, agranulocytosis, hemoglobinopathy
  - Metabolic: hypertriglyceridemia, obesity disorder, monogenic obesity
  - Organ function: liver disease, gallbladder disease, impaired renal function disease
- **Drug Interactions**: The interaction query returned 100 records. Of the 20 listed, the **Major** interactions are:
  - Bupropion
  - Lorcaserin
  - Dolasetron
  - Palonosetron

  The remaining listed interactions are Moderate, including famotidine, loperamide, aprepitant, morphine, dexamethasone, cimetidine, clarithromycin and levofloxacin.

Package insert warnings were not available for this report. Please refer to the package insert for further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
All three predicted indications rest on model scores alone (Evidence Level L5), with no clinical trials or literature.

**To proceed, the following is needed:**
- Mechanism of action data for mirtazapine, and a pharmacological rationale linking it to the predicted disease
- Package insert warnings and contraindications from Medsafe
- Preclinical or clinical evidence (trials or literature) for the predicted indication
- Paediatric safety assessment, particularly for the infant-onset condition
- Clarification of the regulatory pathway

<!-- review:begin nz-lic-20261106-mirtazapine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory pathway, since both New Zealand licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mirtazapine-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "since both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Remeronsoltab (mirtazapine) prescribing information, Organon LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98ad1917-a094-44f5-a28f-a64a8cfcd887) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: mirtazapine prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b4b9b66e-87a1-4dbb-9eaf-71221bcb2265) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

