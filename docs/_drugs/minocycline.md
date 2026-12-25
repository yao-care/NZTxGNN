---
layout: default
title: Minocycline
parent: Model Prediction Only (L5)
nav_order: 302
drugbank_id: DB01017
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-19
monitor_inn: "Minocycline"
predicted_indications: ["punctate epithelial keratoconjunctivitis", "exposure keratitis"]
description: "Minocycline: predicted new indication Punctate epithelial keratoconjunctivitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Minocycline
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Minocycline: Punctate epithelial keratoconjunctivitis
{: .text-alpha }

## One-Sentence Summary

Minocycline is a tetracycline-class antibiotic, originally used for infections such as urinary tract infection, bronchitis, gonorrhoea and acne.
The TxGNN model predicts it may be effective for **punctate epithelial keratoconjunctivitis**,
but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Punctate epithelial keratoconjunctivitis |
| TxGNN Prediction Score | 0.9963 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of minocycline as: Bacterial 70S ribosome inhibitor ([ChEMBL CHEMBL1200881 (minocycline hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200881), CC BY-SA 3.0; accessed 2026-12-01.) Based on known information, minocycline is part of the tetracycline class of antibiotics, its efficacy in bacterial infections and acne is established, and mechanistically it may be applicable to inflammatory ocular surface conditions.

A plausible but unverified rationale is that minocycline has anti-inflammatory and matrix metalloproteinase (MMP) inhibitory activity. Related tetracyclines such as doxycycline are used for ocular surface inflammation, for example meibomian gland dysfunction and blepharitis.

Whether this extends to punctate epithelial keratoconjunctivitis is not supported by the data compiled for this report. The condition may be viral (for example adenoviral) or inflammatory in origin, and an antibiotic would not be expected to help the viral form. The mechanistic link also cannot be checked against the drug's documented pharmacology, because the original mechanism of action is missing.

A second prediction, **exposure keratitis** (score 0.9920), is also at the model-prediction-only stage. Its management centres on protecting the ocular surface (lubrication, lid closure, treating the underlying cause), and no data show that a tetracycline adds benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 690805 | Minomycin | Minocycline hydrochloride | Cap 100 mg | No |
| 472212 | Mino-tabs | Minocycline hydrochloride | Tab 50 mg | No |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-minocycline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for minocycline (listed in the United States as minocycline hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Minocycline hydrochloride extended-release tablets are not bioequivalent to non-modified release minocycline products. Based on pharmacokinetic studies in healthy adults, minocycline hydrochloride extended-release tablets produce a delayed T max at 3.5 to 4 hours as compared to a non-modified release reference minocycline product (T max at 2.25 to 3 hours). At steady-state (Day 6), the mean AUC (0–24) and C max were 33.32 mcg×hr/mL and 2.63 mcg/mL for minocycline hydrochloride extended-release tablets and 46.35 mcg×hr/mL and 2.92 mcg/mL for minocycline hydrochloride capsules, respectively." |

Source: [DailyMed: minocycline hydrochloride prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7b88a48-12b3-461d-b356-0d7ae4e8fd44), label version 2025-04-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-minocycline-1 -->

<!-- review:begin nz-lsmpc-20261225-minocycline-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Mino tabs, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> In the treatment of a variety of infections due to susceptible gram-positive and gram-negative organisms. These infections include:
> Respiratory tract infections: Laryngotracheitis, tracheobronchitis, bronchitis, bronchiolitis, bronchiectasis, bronchopneumonia, pneumonia (single lobe and multilobe), lung abscess.

Source: [Mino tabs — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Minotabtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 472212; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-minocycline-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (not taken from package insert text): kidney disease, liver disease, gallbladder disease, *Clostridium difficile* colitis, perinatal necrotizing enterocolitis, pseudotumor cerebri, intracranial hypertension, pyoureter and dyskinesia of the oesophagus.
- **Drug Interactions**: 100 interactions were identified in total; the first 20 returned include:
  - **Major**: isotretinoin and acitretin. Combining tetracyclines with retinoids is associated with a risk of raised intracranial pressure, which is consistent with the pseudotumor cerebri contraindication above.
  - **Moderate**: ethinylestradiol, amoxicillin, ampicillin, sodium citrate, calcium acetate, calcium phosphate, bismuth subcitrate potassium, balsalazide, aminolevulinic acid (topical), cannabidiol, brentuximab vedotin, asparaginase (*E. coli* and *Erwinia chrysanthemi*) and calaspargase pegol.
  - **Minor**: acetazolamide, hydrochlorothiazide, amiloride and bumetanide.

Please refer to the package insert for the full warnings and contraindications, which were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high TxGNN score (0.9963) but no supporting clinical trials or publications (Evidence Level L5). The mechanism of action data and package insert safety information are both missing, and the cause of the condition (viral versus inflammatory) may determine whether an antibiotic is relevant at all.

**To proceed, the following is needed:**
- Mechanism of action data for minocycline (for example from DrugBank)
- Medsafe package insert warnings and contraindications, to allow safety screening
- A literature and trial search on tetracyclines (minocycline and doxycycline) in punctate epithelial keratoconjunctivitis and ocular surface inflammation
- Clarification of the intended route (systemic or topical ocular), since route compatibility has not been assessed and the New Zealand products are oral forms only
- Review of the major retinoid interactions and the intracranial hypertension contraindication for any proposed use

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-01 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-12-01; earlier version kept in the record) | [ChEMBL CHEMBL1200881 (minocycline hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200881) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: minocycline hydrochloride prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7b88a48-12b3-461d-b356-0d7ae4e8fd44) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Mino tabs added as a quotation | Added a sourced section | [Mino tabs — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Minotabtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

