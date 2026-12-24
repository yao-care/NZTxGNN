---
layout: default
title: Tamsulosin
parent: Model Prediction Only (L5)
nav_order: 438
drugbank_id: DB00706
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Tamsulosin: predicted new indication Ambras type hypertrichosis universalis congenita (evidence level L5). Approved use: Benign prostatic hyperplasia"
monitor_inn: "Tamsulosin"
predicted_indications: ["Ambras type hypertrichosis universalis congenita", "hypertrichosis (disease)", "malformation syndrome with odontal and/or periodontal component", "syndrome with a Dandy-Walker malformation as major feature", "isolated genetic hair shaft abnormality", "hypotrichosis simplex of the scalp", "congenital hypotrichosis milia", "diffuse alopecia areata", "alopecia", "migraine with brainstem aura"]
---

# Tamsulosin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Tamsulosin: From Benign Prostatic Hyperplasia to Ambras Type Hypertrichosis Universalis Congenita
{: .text-alpha }

## One-Sentence Summary

Tamsulosin is an alpha-1 adrenergic receptor antagonist, originally used for symptomatic relief of benign prostatic hyperplasia (BPH).
The TxGNN model predicts it may be effective for **Ambras type hypertrichosis universalis congenita**, but there are **0 clinical trials** and **0 publications** supporting this direction. The prediction rests on the model alone.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Benign prostatic hyperplasia |
| Predicted New Indication | Ambras type hypertrichosis universalis congenita |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for tamsulosin: "The symptoms associated with benign prostatic hyperplasia (BPH) are related to bladder outlet obstruction, which is comprised of two underlying components: static and dynamic. The static component is related to an increase in prostate size caused, in part, by a proliferation of smooth muscle cells in the prostatic stroma. […] Tamsulosin, an alpha 1 adrenoceptor blocking agent, exhibits selectivity for alpha 1 receptors in the human prostate." ([DailyMed: tamsulosin hydrochloride prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f6b6aeab-bedd-4254-8811-4f65cf8a351f), label version 2026-11-12; accessed 2026-11-19.) Based on known pharmacology, tamsulosin is an antagonist of the alpha-1A, alpha-1B and alpha-1D adrenoceptors. Its efficacy in BPH is established, where it relaxes smooth muscle in the prostate and bladder neck to relieve urinary symptoms.

For the predicted indication, the mechanistic link is weak. Ambras type hypertrichosis universalis congenita is a rare congenital condition caused by genomic rearrangements affecting regulation of the *TRPS1* gene. No known mechanism connects alpha-1 adrenergic blockade to this pathway. The very high score (1.0000) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

Other top-ranked predictions show the same pattern. They are mostly rare hair disorders (hypertrichosis, hypotrichosis, hair shaft abnormalities, alopecia areata) and developmental malformation syndromes, and none has supporting trials or literature. The rank 1 prediction is therefore best viewed as a hypothesis-generating output, not as evidence of a therapeutic opportunity.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available for the predicted indication.

For context, two papers were retrieved for the related prediction "alopecia" (rank 9). Neither shows a benefit of tamsulosin:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [33175100](https://pubmed.ncbi.nlm.nih.gov/33175100/) | 2021 | Cohort/Pharmacovigilance | JAMA Dermatology | Investigates suicidality and psychological adverse events with finasteride, a drug used for alopecia and BPH. It does not concern tamsulosin. |
| [32826647](https://pubmed.ncbi.nlm.nih.gov/32826647/) | 2021 | Cohort | Cornea | Examines meibomian gland changes in men with BPH. It is an indirect association with no evidence of efficacy. |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2438526 | Tamsulosin-Rex | Tamsulosin hydrochloride | Cap 400 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-tamsulosin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for tamsulosin (listed in the United States as tamsulosin hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Absorption of tamsulosin hydrochloride from tamsulosin hydrochloride capsules, 0.4 mg is essentially complete ( > 90%) following oral administration under fasting conditions. Tamsulosin hydrochloride exhibits linear kinetics following single and multiple dosing, with achievement of steady-state concentrations by the fifth day of once-a-day dosing." |
| Metabolism | "There is no enantiomeric bioconversion from tamsulosin hydrochloride [R(-) isomer] to the S(+) isomer in humans. Tamsulosin hydrochloride is extensively metabolized by cytochrome P450 enzymes in the liver and less than 10% of the dose is excreted in urine unchanged." |
| Excretion | "On administration of the radiolabeled dose of tamsulosin hydrochloride to 4 healthy volunteers, 97% of the administered radioactivity was recovered, with urine (76%) representing the primary route of excretion compared to feces (21%) over 168 hours." |

Source: [DailyMed: tamsulosin hydrochloride prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=85f3c911-474b-45bb-bdd3-089731390ea0), label version 2026-10-14; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-tamsulosin-1 -->

## Safety Considerations

- **Contraindication-related conditions (from the knowledge graph, not label text)**: multiple system atrophy, postural orthostatic tachycardia syndrome, orthostatic hypotension, liver disease, gallbladder disease, priapism, and intraoperative floppy iris syndrome.
- **Drug Interactions**: The interaction query returned only pharmacological target data, not drug-drug interactions. Tamsulosin binds the alpha-1A, alpha-1B and alpha-1D adrenoceptors. No specific interacting drugs were identified.

Please refer to the package insert for full warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN score. There are no clinical trials or publications, and no plausible mechanistic link exists between alpha-1 blockade and a congenital hypertrichosis driven by *TRPS1* regulatory changes. In addition, the package insert safety data have not been retrieved.

<!-- review:begin nz-lic-20261106-tamsulosin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "In addition, the only New Zealand authorization has been cancelled, and the package insert safety data have not been retrieved." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-tamsulosin-1 -->

**To proceed, the following is needed:**
- Mechanism of action data, to allow a proper mechanistic-link assessment
- Package insert warnings and contraindications from Medsafe, to enable safety screening
- Any preclinical or biological evidence connecting alpha-1 adrenergic signalling to hair follicle regulation or *TRPS1* pathways
- Review of the other top-ranked predictions, none of which currently has supporting evidence either
- Assessment of route compatibility and similarity to the original indication, both still pending

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "the only New Zealand authorization has been cancelled, and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: tamsulosin hydrochloride prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f6b6aeab-bedd-4254-8811-4f65cf8a351f) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: tamsulosin hydrochloride prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=85f3c911-474b-45bb-bdd3-089731390ea0) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

