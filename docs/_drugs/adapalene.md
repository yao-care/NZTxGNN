---
layout: default
title: Adapalene
parent: Model Prediction Only (L5)
nav_order: 22
evidence_level: L5
indication_count: 1
monitor_inn: "ADAPALENE"
predicted_indications: ["zinc, elevated plasma"]
last_modified_at: 2026-11-19
description: "Adapalene: predicted new indication zinc, elevated plasma (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Adapalene
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Adapalene: third-generation topical retinoid → zinc, elevated plasma
{: .text-alpha }

## One-Sentence Summary

Adapalene is a topical retinoid that selectively binds retinoid receptors RAR-beta and RAR-gamma and modulates keratinocyte differentiation and inflammation.
The TxGNN model predicts it may be relevant to **zinc, elevated plasma**, but **no clinical trials and no publications** in the data compiled for this report support this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | zinc, elevated plasma |
| TxGNN Prediction Score | 0.9951 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for adapalene: "Adapalene binds to specific retinoic acid nuclear receptors but does not bind to cytosolic receptor protein. Biochemical and pharmacological profile studies have demonstrated that adapalene is a modulator of cellular differentiation, keratinization, and inflammatory processes." ([DailyMed: Differin (adapalene) prescribing information, Galderma Laboratories, L.P.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0031324-92a6-4c11-90e2-c2818f7278ec), label version 2023-12-27; accessed 2026-11-19.) Based on general knowledge, adapalene is a third-generation topical retinoid. It acts on RAR-beta and RAR-gamma and affects keratinocyte differentiation and inflammation.

No established mechanistic link has been found between retinoid receptor signalling and systemic zinc handling (for example zinc transporters, metallothionein or albumin binding). The prediction score comes from a model-based pattern only and is not backed by any clinical or literature evidence.

Elevated plasma zinc is a laboratory finding rather than a well-defined disease. This makes it a weak therapeutic target for a topical skin agent. The prediction should be treated as a hypothesis and not as a reason to act.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 456160 | Differin | Adapalene | Gel 0.1% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The data compiled for this report show the product as a topical gel only. No other routes of administration are recorded.

<!-- review:begin nz-pk-20261224-adapalene-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for adapalene. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Systemic exposure of adapalene following topical application of Adapalene Gel, 0.3% was evaluated in a clinical trial. Sixteen acne subjects were treated once daily for 10 days with 2 grams of Adapalene Gel, 0.3% applied to the face, chest and back, corresponding to approximately 2 mg/cm 2. Fifteen subjects had quantifiable (LOQ = 0.1 ng/mL) adapalene levels resulting in a mean C max of 0.553 ± 0.466 ng/mL on Day 10 of treatment. The mean AUC 0-24hr was 8.37 ± 8.46 ng∙h/mL as determined in 15 of the 16 subjects on Day 10." |

Source: [DailyMed: adapalene prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ca37576a-09aa-4ee8-9dc4-8ad76b999fcf), label version 2026-06-03; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-adapalene-1 -->

## Safety Considerations

- **Drug Interactions**: 58 possible interactions were recorded, none with a severity grade (all graded "Unknown"). Examples include doxycycline, tetracycline, minocycline, metronidazole, prednisone, triamcinolone, budesonide, omeprazole, pantoprazole and ibuprofen.
- **Related conditions of concern**: Adapalene has recorded contraindication relations with photosensitivity disease, photoparoxysmal response, exfoliative dermatitis and dermatitis. These are not taken from label text and should be checked against the package insert.

Please refer to the package insert for further safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no supporting trials or publications, no plausible mechanism, and a target that is a laboratory finding rather than a disease. A topical agent is also an unlikely fit for a systemic plasma zinc abnormality.

**To proceed, the following is needed:**
- Any study that directly examines adapalene and plasma zinc levels
- A plausible mechanism linking retinoid receptor signalling to zinc homeostasis
- Mechanism-of-action data for adapalene
- Package insert warnings and contraindications from Medsafe
- A review of whether a topical product can reach systemic exposure relevant to this target

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data for this drug are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Differin (adapalene) prescribing information, Galderma Laboratories, L.P.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0031324-92a6-4c11-90e2-c2818f7278ec) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: adapalene prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ca37576a-09aa-4ee8-9dc4-8ad76b999fcf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

