---
layout: default
title: Ceftriaxone
parent: Model Prediction Only (L5)
nav_order: 89
evidence_level: L5
indication_count: 5
monitor_inn: "CEFTRIAXONE"
predicted_indications: ["hyperamylasemia", "polyclonal hyperviscosity syndrome", "congenital analbuminemia", "blood group incompatibility", "chronic otitis media"]
last_modified_at: 2026-11-19
description: "Ceftriaxone: predicted new indication hyperamylasemia (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Ceftriaxone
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

## Ceftriaxone: Third-generation cephalosporin antibiotic → hyperamylasemia
{: .text-alpha }

## One-Sentence Summary

Ceftriaxone is an injectable beta-lactam antibiotic that inhibits bacterial cell wall synthesis.
The TxGNN model predicts it may be relevant to **hyperamylasemia**, but this prediction rests on a model score only: **0 clinical trials** and no publications that study ceftriaxone as a treatment for this condition.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | hyperamylasemia |
| TxGNN Prediction Score | 0.9939 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for ceftriaxone: "Ceftriaxone is an antibacterial drug. […] Ceftriaxone is a bactericidal agent that acts by inhibition of bacterial cell wall synthesis. Ceftriaxone has activity in the presence of some beta-lactamases, both penicillinases and cephalosporinases, of Gram-negative and Gram-positive bacteria." ([DailyMed: Ceftriaxone And Dextrose (ceftriaxone) prescribing information, B. Braun Medical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=67153914-16bc-490d-82d7-638061618467), label version 2022-01-13; accessed 2026-11-19.) Ceftriaxone is known as a beta-lactam antibiotic that inhibits bacterial cell wall synthesis, and it is used against bacterial infections.

Hyperamylasemia, however, is a laboratory finding (raised blood amylase) and not an infectious disease. No clear mechanistic link between an antibacterial agent and this finding has been identified. The retrieved publications describe hyperamylasemia as a secondary finding in other conditions (for example Weil syndrome and intracranial bleeding), or describe ceftriaxone given to prevent infection after endoscopic papillosphincterotomy, where the antibiotic targets infection and not amylase levels. The high score is therefore not backed by clinical evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [10458061](https://pubmed.ncbi.nlm.nih.gov/10458061/) | 1999 | Clinical study | Bratislavske lekarske listy | 30 patients received ceftriaxone 1 g to prevent infection after endoscopic papillosphincterotomy, compared with 30 without it; the bacteria found in bile were sensitive to ceftriaxone. It targets infection, not amylase. |
| [7522351](https://pubmed.ncbi.nlm.nih.gov/7522351/) | 1994 | Cohort | Southern Medical Journal | In 38 patients with intracranial bleeding, raised pancreatic enzymes occurred without pancreatitis. Ceftriaxone was not studied. |
| [36263834](https://pubmed.ncbi.nlm.nih.gov/36263834/) | 2023 | Case report | Revista espanola de enfermedades digestivas | Weil syndrome with upper gastrointestinal bleeding. Not a study of ceftriaxone for hyperamylasemia. |

None of these publications tests ceftriaxone as a treatment for hyperamylasemia.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2428644 | Ceftriaxone-AFT | Ceftriaxone | Inj 1 g vial | Yes |
| 2400820 | Ceftriaxone-AFT | Ceftriaxone | Inj 500 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-ceftriaxone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ceftriaxone (listed in the United States as ceftriaxone sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Ceftriaxone is reversibly bound to human plasma proteins and the binding of ceftriaxone decreases with increasing concentration from a value of 95% at plasma concentrations less than 25 mcg/mL to 85% at plasma concentration of 300 mcg/mL. Over a 0.15 to 3 g dose range in healthy adult subjects, the apparent volume of distribution ranged from 5.8 to 13.5 L. Ceftriaxone crosses the blood placenta barrier." |
| Excretion | "Ceftriaxone concentrations in urine are shown in Table 5." |

Source: [DailyMed: Ceftriaxone (ceftriaxone sodium) prescribing information, Samson Medical Technologies, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5cd2d96f-83e5-4326-ae87-d0ede4ba493a), label version 2023-01-15; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ceftriaxone-1 -->

<!-- review:begin nz-lsmpc-20261225-ceftriaxone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ceftriaxone-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ceftriaxone-AFT is indicated in the treatment of the following infections when caused by susceptible aerobic organisms:
> Lower Respiratory Tract Infections

Source: [Ceftriaxone-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/ceftriaxoneaftinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2400820; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ceftriaxone-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were recorded. The main ones with a Major rating are calcium chloride, calcium glucoheptonate and calcium gluconate. Moderate ratings include kanamycin, neomycin, streptomycin and picosulfuric acid.

Please refer to the package insert for further safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no clinical trials, no publications that test ceftriaxone for hyperamylasemia, and no plausible mechanism. Hyperamylasemia is a laboratory finding and not an infection that an antibiotic would treat.

**To proceed, the following is needed:**
- A plausible mechanistic hypothesis linking ceftriaxone to amylase elevation
- Mechanism of action data and package insert warnings and contraindications
- Direct clinical or preclinical evidence in hyperamylasemia, if the question is pursued

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ceftriaxone And Dextrose (ceftriaxone) prescribing information, B. Braun Medical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=67153914-16bc-490d-82d7-638061618467) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Ceftriaxone (ceftriaxone sodium) prescribing information, Samson Medical Technologies, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5cd2d96f-83e5-4326-ae87-d0ede4ba493a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ceftriaxone-AFT added as a quotation | Added a sourced section | [Ceftriaxone-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/ceftriaxoneaftinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

