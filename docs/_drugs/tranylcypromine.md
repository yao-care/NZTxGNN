---
layout: default
title: Tranylcypromine
parent: Model Prediction Only (L5)
nav_order: 461
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
monitor_inn: "tranylcypromine"
predicted_indications: ["benign paroxysmal torticollis of infancy", "Ohdo syndrome and variants", "agoraphobia", "blepharophimosis - intellectual disability syndrome, Ohdo type", "neurotic disorder", "ligneous conjunctivitis", "Keppen-Lubinsky syndrome"]
description: "Tranylcypromine: predicted new indication Benign paroxysmal torticollis of infancy (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Tranylcypromine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Tranylcypromine: Benign paroxysmal torticollis of infancy
{: .text-alpha }

## One-Sentence Summary

Tranylcypromine (brand name Parnate) is an irreversible monoamine oxidase inhibitor (MAOI) originally used to treat depression and anxiety disorders.
The TxGNN model predicts it may be effective for **benign paroxysmal torticollis of infancy**, but **no clinical trials and no publications** currently support this prediction.
The prediction comes from the TxGNN model (deep learning) alone and has no mechanistic or clinical backing.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Benign paroxysmal torticollis of infancy |
| TxGNN Prediction Score | 0.9967 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for tranylcypromine: "The mechanism of action of PARNATE as an antidepressant is not fully understood, but is presumed to be linked to potentiation of monoamine neurotransmitter activity in the central nervous system (CNS) resulting from its irreversible inhibition of the enzyme monoamine oxidase (MAO)." ([DailyMed: Parnate (tranylcypromine sulfate) prescribing information, Advanz Pharma (US) Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b72d8187-dfcc-4ea0-b5e9-c0be95b69a27), label version 2025-07-02; accessed 2026-11-19.) Tranylcypromine is known as an irreversible, non-selective MAOI. It raises brain levels of serotonin, noradrenaline and dopamine, and its efficacy in depression and anxiety is well established. It also inhibits LSD1 (KDM1A), an epigenetic enzyme, which is relevant to some of the other predicted conditions but not to this one.

Benign paroxysmal torticollis of infancy is a self-limiting movement disorder of infants. It is related to the migraine spectrum and to channelopathies (for example CACNA1A variants). The review found no plausible mechanistic link between MAO inhibition and this condition. The high score of 0.9967 comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological or clinical evidence.

Giving an irreversible MAOI to infants is also hard to justify. The drug carries serious dietary (tyramine) and drug-interaction risks, with 151 interactions recorded. Without supporting evidence, this prediction is not credible as a repurposing opportunity.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2315076 | Parnate | Tranylcypromine sulphate | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-tranylcypromine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Parnate, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Parnate is indicated for the treatment of symptoms of depressive illness especially where treatment with other types of anti-depressants has failed. It is not recommended for use in mild depressive states resulting from temporary situational difficulties.

Source: [Parnate — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/Parnatetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2315076; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-tranylcypromine-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (taken from drug–disease graph edges, not from product label text): hypertension and hypertensive disorders; orthostatic hypotension and related autonomic conditions (multiple system atrophy, postural orthostatic tachycardia syndrome); epilepsy; kidney, liver and gallbladder disease; bipolar disorder and major affective disorder; diabetes mellitus and diabetic ketoacidosis; substance abuse or dependence; coronary artery disease, heart conduction disease, sudden cardiac arrest and other cardiovascular disease; phaeochromocytoma and related adrenal or paraganglioma tumours; hyperthyroidism and Graves disease.
- **Drug interactions**: 151 interactions are recorded in total. The major ones among those retrieved include isometheptene, bupropion, morphine, lorcaserin, diethylpropion, phentermine, dolasetron and palonosetron. Moderate interactions include epinephrine, several antidiabetic agents (chlorpropamide, glimepiride, repaglinide, insulin aspart) and bowel-preparation agents.
- **Other risks noted in the literature compiled for this report**: dietary tyramine reactions (including a historical fatal case with cheese), serotonin syndrome when combined with serotonergic drugs, and withdrawal or discontinuation phenomena after abrupt stopping.

Please refer to the package insert for the full warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a score from the TxGNN model (deep learning), with no trials, no publications and no mechanistic link. The target population is infants, and an irreversible MAOI with major dietary and interaction hazards is a poor fit for them.

<!-- review:begin nz-lic-20261106-tranylcypromine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The target population is infants, and an irreversible MAOI with major dietary and interaction hazards is a poor fit for them. The product is currently marketed in New Zealand, with 1 valid licence of 1." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-tranylcypromine-2 -->

**To proceed, the following is needed:**
- Any mechanistic or clinical evidence linking MAO or LSD1 inhibition to this condition
- Detailed mechanism-of-action data
- The package insert (warnings and contraindications), which was not available for review
- A paediatric safety assessment, including dietary and drug-interaction risk

<!-- review:begin nz-lic-20261031-tranylcypromine-1 -->

> **Review correction (2026-10-31)**: Originally stated: "A paediatric safety assessment, including dietary and drug-interaction risk / A route to supply, since the only New Zealand licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-tranylcypromine-1 -->

**Note on other candidates in the same analysis:** Several other predicted indications have much stronger support. Neurotic depression (evidence level L2) and melancholia (L3) both fall within tranylcypromine's existing depressive-disorder scope and were rated "Proceed with Guardrails". Agoraphobia, dysthymic disorder and neurotic disorder were rated "Research Question". Any further evaluation effort would be better spent on these than on the rank 1 prediction.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "A route to supply, since the only New Zealand licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The product is currently marketed in New Zealand, with 1 valid licence of 1" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Parnate (tranylcypromine sulfate) prescribing information, Advanz Pharma (US) Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b72d8187-dfcc-4ea0-b5e9-c0be95b69a27) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Parnate added as a quotation | Added a sourced section | [Parnate — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/Parnatetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

