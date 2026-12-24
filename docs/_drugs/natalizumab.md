---
layout: default
title: Natalizumab
parent: Model Prediction Only (L5)
nav_order: 317
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "NATALIZUMAB"
predicted_indications: ["bronchitis", "parapsoriasis", "psoriasis", "severe nonproliferative diabetic retinopathy", "acute lichenoid pityriasis"]
description: "Natalizumab: predicted new indication Bronchitis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Natalizumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Natalizumab: Bronchitis
{: .text-alpha }

## One-Sentence Summary

Natalizumab is a monoclonal antibody originally used for Crohn's disease, inflammatory bowel disease and multiple sclerosis.
The TxGNN model predicts it may be effective for **bronchitis**, but there are **no clinical trials and no publications** supporting this prediction.
It is a computational prediction only, and the evidence base is very weak.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Bronchitis |
| TxGNN Prediction Score | 0.9946 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for natalizumab: "Natalizumab binds to the α4-subunit of α4β1 and α4β7 integrins expressed on the surface of all leukocytes except neutrophils, and inhibits the α4-mediated adhesion of leukocytes to their counter-receptor(s). The receptors for the α4 family of integrins include vascular cell adhesion molecule-1 (VCAM-1), which is expressed on activated vascular endothelium, and mucosal addressin cell adhesion molecule-1 (MAdCAM-1) present on vascular endothelial cells of the gastrointestinal tract." ([DailyMed: Tysabri (natalizumab) prescribing information, Biogen Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c5fdde91-1989-4dd2-9129-4f3323ea2962), label version 2026-10-09; accessed 2026-11-19.) Based on known pharmacology, natalizumab blocks alpha-4 integrin and limits leukocyte trafficking into inflamed tissue. This is the basis of its use in multiple sclerosis and Crohn's disease.

Theoretically, reducing leukocyte migration could dampen airway inflammation, which is the link behind the model's prediction. However, natalizumab's immunosuppressive effect also raises infection risk, including respiratory infection. A plausible benefit is therefore not supported by any clinical data, and the prediction remains computational only.

Other predictions from the model were also reviewed and are weaker or unfavourable:
- **Psoriasis (score 0.9919)**: The literature is conflicting. One cohort or case series of 18 MS patients (PMID 33589543, 2021) reported improvement of comorbid psoriasis. Several case reports describe natalizumab inducing or aggravating psoriasis (PMIDs 35646438, 28905124, 30323758). Evidence stays at the case-report level and safety concerns outweigh the signal of benefit.
- **Parapsoriasis (0.9937) and acute lichenoid pityriasis (0.9904)**: The only evidence is a 2020 case report of dermatologic adverse events (PMID 32470781). It suggests natalizumab may cause these conditions rather than treat them.
- **Severe nonproliferative diabetic retinopathy (0.9918)**: No trials or literature. It has only a theoretical rationale, and the PML risk is a major barrier for a non-life-threatening indication.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for bronchitis.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2467062 | Tysabri | Natalizumab | Inj 20 mg per ml, 15 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-natalizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for natalizumab (listed in the United States as natalizumab-sztn). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Multiple Sclerosis (MS) Patients In patients with MS, following the repeat intravenous administration of a 300 mg dose of natalizumab, the mean ± SD maximum observed serum concentration was 110 ± 52 mcg/mL. Mean average steady-state trough concentrations ranged from 23 mcg/mL to 29 mcg/mL. The observed time to steady-state was approximately 24 weeks after every four weeks of dosing. The mean ± SD half-life, volume of distribution, and clearance of natalizumab were 11 ± 4 days, 5.7 ± 1.9 L, and 16 ± 5 mL/hour, respectively." |

Source: [DailyMed: Tyruko (natalizumab-sztn) prescribing information, Sandoz Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ef653c36-dd4b-4e71-9d2d-40b8fea24b67), label version 2026-12-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-natalizumab-1 -->

## Safety Considerations

- **Contraindication (knowledge graph)**: Progressive multifocal leukoencephalopathy (PML). This comes from the knowledge graph, not from label text. Multiple reviews (e.g., PMIDs 20298966, 19647202, 30324046) describe natalizumab-associated PML, a rare and often fatal brain infection caused by JC virus.
- **Drug Interactions**: 100 interactions were found. Major interactions include:
  - Corticosteroids: hydrocortisone, prednisolone, prednisone, dexamethasone, betamethasone, budesonide, triamcinolone
  - Immunosuppressants and cytotoxics: mercaptopurine, trimetrexate, levamisole
  - Radiopharmaceuticals: iobenguane (I-131), ibritumomab tiuxetan, tositumomab (with and without I-131)
- Moderate: naltrexone. Minor: zinc salts (sulfate, acetate, gluconate, chloride).
- Case reports describe paradoxical skin reactions (psoriasis-type disease) during treatment.
- Immunosuppression may raise the risk of infections, including respiratory infections, which is directly relevant to a bronchitis indication.

Package insert warnings and contraindications were not available. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The high TxGNN score (0.9946) for bronchitis is not backed by any clinical trial or publication. Natalizumab's infection and PML risks argue against pursuing this indication now.

<!-- review:begin nz-lic-20261106-natalizumab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Natalizumab's infection and PML risks, together with the cancelled New Zealand authorization, argue against pursuing this indication now." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-natalizumab-1 -->

**To proceed, the following is needed:**
- Preclinical or mechanistic evidence for alpha-4 integrin blockade in airway inflammation
- Package insert warnings and contraindications (Medsafe) for safety screening
- Detailed mechanism of action data (DrugBank)
- A risk-benefit assessment addressing PML and respiratory infection risk
- Clarification of the regulatory and supply status in New Zealand

<!-- review:begin nz-lic-20261106-natalizumab-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory and supply status in New Zealand, given the cancelled authorization" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-natalizumab-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "together with the cancelled New Zealand authorization" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled authorization" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tysabri (natalizumab) prescribing information, Biogen Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c5fdde91-1989-4dd2-9129-4f3323ea2962) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Tyruko (natalizumab-sztn) prescribing information, Sandoz Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ef653c36-dd4b-4e71-9d2d-40b8fea24b67) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

