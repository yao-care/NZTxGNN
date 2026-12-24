---
layout: default
title: Rasagiline
parent: Model Prediction Only (L5)
nav_order: 399
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
description: "Rasagiline: predicted new indication PLA2G6-associated neurodegeneration (evidence level L5). Approved use: Parkinson disease (and related parkinsonian syndromes)"
monitor_inn: "RASAGILINE"
predicted_indications: ["PLA2G6-associated neurodegeneration", "Rasmussen subacute encephalitis", "myelitis", "paralysis agitans, juvenile, of Hunt", "transaldolase deficiency", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis"]
---

# Rasagiline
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

## Rasagiline: From Parkinson Disease to PLA2G6-Associated Neurodegeneration
{: .text-alpha }

## One-Sentence Summary

Rasagiline is a MAO-B inhibitor originally used to treat Parkinson disease and related parkinsonian syndromes.
The TxGNN model predicts it may be effective for **PLA2G6-associated neurodegeneration**,
but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the prediction is based on the computational model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Parkinson disease (and related parkinsonian syndromes) |
| Predicted New Indication | PLA2G6-associated neurodegeneration |
| TxGNN Prediction Score | 0.9971 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for rasagiline: "AZILECT is a selective, irreversible MAO-B inhibitor indicated for the treatment of idiopathic Parkinson’s disease. The results of a clinical trial designed to examine the effects of AZILECT on blood pressure when it is administered with increasing doses of tyramine indicates the functional selectivity can be incomplete when healthy subjects ingest large amounts of tyramine while receiving recommended doses of AZILECT. […] In ex vivo animal studies in brain, liver, and intestinal tissues, rasagiline was shown to be a potent, irreversible monoamine oxidase type B (MAO-B) selective inhibitor." ([DailyMed: Azilect (rasagiline mesylate) prescribing information, Teva Neuroscience, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a40d0e73-3f9f-4b01-979d-402c9cdaeb60), label version 2020-06-30; accessed 2026-11-20.) Rasagiline is generally known as a MAO-B inhibitor, which preserves striatal dopamine, and its efficacy in Parkinson disease is established. It has also been proposed to have neuroprotective effects (anti-apoptotic, mitochondrial stabilization).

PLA2G6-associated neurodegeneration includes infantile neuroaxonal dystrophy and PLA2G6-related dystonia-parkinsonism. The parkinsonian phenotype overlaps with rasagiline's approved use, so symptomatic dopaminergic benefit is theoretically possible. However, there is no evidence that rasagiline acts on the underlying PLA2G6 lipid-metabolism and mitochondrial defect. The very high score is a computational prediction only and should be interpreted cautiously.

**Other predicted indications (all L4–L5, all Hold, with no trials or literature):**

| Rank | Predicted Indication | TxGNN Score | Evidence Level | Assessment |
|------|------|------|------|------|
| 2 | Rasmussen subacute encephalitis | 0.9956 | L5 | No clear mechanistic link; likely reflects network proximity |
| 3 | Myelitis | 0.9932 | L5 | Speculative; standard treatment is immunomodulatory |
| 4 | Paralysis agitans, juvenile, of Hunt | 0.9925 | L5 | Historical term for juvenile parkinsonism; likely a re-labeling of an existing indication rather than true repurposing; safety and efficacy in young patients not established |
| 5 | Transaldolase deficiency | 0.9919 | L5 | No recognized relationship to MAO-B inhibition; the score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence |
| 6 | Polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis | 0.9901 | L5 | A symptomatic MAO-B inhibitor is not expected to alter structural malformations |

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2611449 | Azilect | Rasagiline | Tab 1 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-rasagiline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for rasagiline. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Rasagiline is rapidly absorbed, reaching peak plasma concentration (C max ) in approximately 1 hour. The absolute bioavailability of rasagiline is about 36%." |
| Distribution | "The mean volume of distribution at steady-state is 87 L, indicating that the tissue binding of rasagiline is in excess of plasma protein binding. Plasma protein binding ranges from 88-94% with mean extent of binding of 61-63% to human albumin over the concentration range of 1-100 ng/mL." |
| Metabolism and Elimination | "Rasagiline undergoes almost complete biotransformation in the liver prior to excretion. The metabolism of rasagiline proceeds through two main pathways: N-dealkylation and/or hydroxylation to yield 1-aminoindan (AI), 3-hydroxy-N-propargyl-1 aminoindan (3-OH-PAI) and 3-hydroxy-1-aminoindan (3-OH-AI)." |

Source: [DailyMed: rasagiline prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e8771c7e-5ecf-47dc-a0fd-4d12e85631a6), label version 2025-08-25; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-rasagiline-1 -->

## Safety Considerations

- **Disease associations flagged as contraindications in the knowledge graph** (not taken from label text): hypertension and hypertensive disorder, multiple system atrophy, postural orthostatic tachycardia syndrome, orthostatic hypotension, drug-induced dyskinesia, epilepsy, bipolar disorder and major affective disorder, liver disease, gallbladder disease, melanoma, pheochromocytoma and sympathetic paraganglioma, and several cancers (duodenum, small intestine, heart, adrenal gland).
- **Drug Interactions**: 100 interactions were identified; the 20 retrieved include:
  - **Major**: bupropion, morphine.
  - **Moderate**: epinephrine, cimetidine, chlorpropamide, glimepiride, diethylpropion, phentermine, difenoxin, diphenoxylate, dronabinol, obeticholic acid, and multiple insulin products (aspart, degludec, detemir, glargine, glulisine, human isophane, human regular, inhaled human).

Please refer to the package insert for label warnings and contraindications, which were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests entirely on a computational score, with no clinical trials or publications. The mechanistic link to PLA2G6-associated neurodegeneration is only symptomatic and theoretical.

<!-- review:begin nz-lic-20261106-rasagiline-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The mechanistic link to PLA2G6-associated neurodegeneration is only symptomatic and theoretical, and the New Zealand authorization has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rasagiline-2 -->

**To proceed, the following is needed:**
- Mechanism of action data for rasagiline
- Package insert warnings and contraindications from Medsafe
- Preclinical or clinical evidence in PLA2G6-associated neurodegeneration (e.g., case series or disease-model studies)

<!-- review:begin nz-lic-20261106-rasagiline-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Preclinical or clinical evidence in PLA2G6-associated neurodegeneration (e.g., case series or disease-model studies) / A clear regulatory pathway given the cancelled New Zealand authorization" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rasagiline-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "A clear regulatory pathway given the cancelled New Zealand authorization" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and the New Zealand authorization has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Azilect (rasagiline mesylate) prescribing information, Teva Neuroscience, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a40d0e73-3f9f-4b01-979d-402c9cdaeb60) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism and Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: rasagiline prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e8771c7e-5ecf-47dc-a0fd-4d12e85631a6) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

