---
layout: default
title: Bedaquiline
parent: Model Prediction Only (L5)
nav_order: 58
evidence_level: L5
indication_count: 4
monitor_inn: "BEDAQUILINE"
predicted_indications: ["vulvovaginal candidiasis", "fascioliasis", "urea cycle disorder", "esophageal candidiasis"]
last_modified_at: 2026-11-20
description: "Bedaquiline: predicted new indication Vulvovaginal candidiasis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Bedaquiline
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Bedaquiline: mycobacterial ATP synthase inhibitor → vulvovaginal candidiasis
{: .text-alpha }

## One-Sentence Summary

Bedaquiline is an antimycobacterial drug that inhibits the ATP synthase of mycobacteria. The TxGNN model predicts it may be effective for **vulvovaginal candidiasis**, but **no clinical trials and no publications** currently support this direction, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Vulvovaginal candidiasis |
| TxGNN Prediction Score | 0.9988 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Bedaquiline targets subunit c of the mycobacterial ATP synthase. This is a bacterial-specific target and is not a validated antifungal target. According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for bedaquiline: "Bedaquiline is a diarylquinoline antimycobacterial drug. […] SIRTURO is a diarylquinoline antimycobacterial drug that inhibits mycobacterial ATP (adenosine 5'- triphosphate) synthase, by binding to subunit c of the enzyme that is essential for the generation of energy in M. tuberculosis." ([DailyMed: Sirturo (bedaquiline fumarate) prescribing information, Janssen Products, LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1534c9ae-4948-4cf4-9f66-222a99db6d0e), label version 2025-10-17; accessed 2026-11-20.)

On current information there is no clear mechanistic link between inhibiting mycobacterial energy metabolism and treating *Candida* infection of the vulvovagina. The high model score is most likely an artefact of the network-based prediction rather than a pharmacological signal. The prediction should be treated as a hypothesis only, and no basis exists to expect clinical benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2659956 | Sirturo | Bedaquiline | Tab 100mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-bedaquiline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for bedaquiline (listed in the United States as bedaquiline fumarate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Elimination | "After reaching C max, bedaquiline concentrations decline tri-exponentially. Apparent clearance of bedaquiline 2.62 L/h Apparent clearance of M2 4.95 L/h Terminal half-life ~ 5.5 months for both bedaquiline and N monodesmethyl metabolite (M2)" |
| Metabolism | "Metabolized to the M2 by CYP3A4; Relative exposure M2 versus bedaquiline: 23%~31% Excretion Major route of excretion Fecal excretion is the major route of elimination %Excreted unchanged in urine less than or equal to 0.001% of the dose in clinical studies Specific Populations Patients with Hepatic Impairment: After single-dose administration of 400 mg SIRTURO to 8 adult patients with moderate hepatic impairment (Child-Pugh B), mean exposure to bedaquiline and M2 (AUC 672h ) was approximately 20% lower compared to healthy adults." |

Source: [DailyMed: Sirturo (bedaquiline fumarate) prescribing information, Janssen Products, LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1534c9ae-4948-4cf4-9f66-222a99db6d0e), label version 2025-10-17; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-bedaquiline-1 -->

<!-- review:begin nz-lsmpc-20261225-bedaquiline-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Sirturo, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Adult and Paediatric Patients (12 years to less than 18 years of age)
> SIRTURO is indicated as part of combination therapy in adult (≥ 18 years) and paediatric patients (12 years to less than 18 years of age and weighing at least 30 kg) with pulmonary tuberculosis (TB) due to Mycobacterium tuberculosis resistant to at least rifampicin and isoniazid.

Source: [Sirturo — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Sirturotab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2659956; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-bedaquiline-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction database. The entries listed here are a sample of the main ones.
  - **Major**: dexamethasone, clarithromycin, picosulfuric acid, polyethylene glycol (3350 with electrolytes), dolasetron, palonosetron, sodium sulfate
  - **Moderate**: acarbose, famotidine, doxycycline, pioglitazone, loperamide, bupropion, bisacodyl, chenodeoxycholic acid, minocycline, oxandrolone, oxymetholone, tetracycline, naltrexone

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no supporting trials or publications, and no plausible mechanistic link to an antifungal effect. Evidence is at the model-prediction-only level (L5).

**To proceed, the following is needed:**
- In vitro antifungal activity data against *Candida* species
- A defined mechanistic hypothesis for activity in this disease
- Package insert warnings and contraindications, and detailed mechanism of action data
- Route-of-administration compatibility assessment for a vulvovaginal indication

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-20 | "Detailed mechanism of action data is not otherwise available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Sirturo (bedaquiline fumarate) prescribing information, Janssen Products, LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1534c9ae-4948-4cf4-9f66-222a99db6d0e) |
| 2026-12-24 | Pharmacokinetics section added (Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Sirturo (bedaquiline fumarate) prescribing information, Janssen Products, LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1534c9ae-4948-4cf4-9f66-222a99db6d0e) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Sirturo added as a quotation | Added a sourced section | [Sirturo — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Sirturotab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

