---
layout: default
title: Abacavir
parent: Model Prediction Only (L5)
nav_order: 11
evidence_level: L5
indication_count: 3
monitor_inn: "abacavir"
predicted_indications: ["simian immunodeficiency virus infection", "feline acquired immunodeficiency syndrome", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter"]
last_modified_at: 2026-11-24
description: "Abacavir: predicted new indication simian immunodeficiency virus infection (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Abacavir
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

## Abacavir: Nucleoside reverse transcriptase inhibitor → simian immunodeficiency virus infection
{: .text-alpha }

## One-Sentence Summary

Abacavir is a nucleoside reverse transcriptase inhibitor (NRTI) used against HIV.
The TxGNN model predicts it may be active against **simian immunodeficiency virus infection**, a non-human primate lentiviral infection.
Support is thin: **0 clinical trials** and **1 publication**, an in vitro susceptibility study.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | simian immunodeficiency virus infection |
| TxGNN Prediction Score | 0.9979 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of abacavir as: Human immunodeficiency virus type 1 reverse transcriptase inhibitor ([ChEMBL CHEMBL4303288 (abacavir sulfate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL4303288), CC BY-SA 3.0; accessed 2026-12-01.) Based on known pharmacology, abacavir is an NRTI. It is phosphorylated intracellularly to carbovir triphosphate, which terminates proviral DNA chain elongation by blocking reverse transcriptase.

Simian immunodeficiency virus (SIV) is a lentivirus closely related to HIV, and its reverse transcriptase is homologous. Mechanistically, an NRTI active against HIV could therefore be expected to act on SIV as well.

SIV infection is mainly a non-human primate research model, not an established human clinical indication. The high score therefore reflects viral similarity to HIV rather than a true new therapeutic opportunity for patients.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [15040537](https://pubmed.ncbi.nlm.nih.gov/15040537/) | 2004 | In vitro susceptibility study | Antiviral Therapy | Evaluated 16 approved anti-HIV drugs and one experimental drug against HIV-2, SIV (mac251, B670) and SHIV strains, to inform treatment and post-exposure prophylaxis |

This is indirect preclinical evidence. It shows how SIV responds to anti-HIV compounds in cell culture, with no human or in vivo efficacy data.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 378038 | Ziagen | Abacavir sulphate | Tab 300 mg | Yes |
| 2632365 | Abacavir/Lamivudine Viatris | Abacavir sulphate with lamivudine | Tab 600 mg with lamivudine 300 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Licence-level details are provided separately by the site.

<!-- review:begin nz-lic-20261106-abacavir-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Abacavir is listed as marketed in New Zealand. Licence-level details are provided separately by the site." Removed: its description of the New Zealand products did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-abacavir-1 -->

<!-- review:begin nz-pk-20261224-abacavir-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for abacavir. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following oral administration, abacavir is rapidly absorbed and extensively distributed. The geometric mean absolute bioavailability of the tablet was 83%." |
| Distribution | "The apparent volume of distribution after IV administration of abacavir was 0.86 ± 0.15 L per kg, suggesting that abacavir distributes into extravascular space. In 3 subjects, the CSF AUC (0-6 h) to plasma abacavir AUC (0-6 h) ratio ranged from 27% to 33%." |
| Elimination | "In single-dose trials, the observed elimination half-life (t½) was 1.54 ± 0.63 hours. After intravenous administration, total clearance was 0.80 ± 0.24 L per hour per kg (mean ± SD)." |
| Metabolism | "In humans, abacavir is not significantly metabolized by cytochrome P450 enzymes. The primary routes of elimination of abacavir are metabolism by alcohol dehydrogenase to form the 5¢-carboxylic acid and glucuronyl transferase to form the 5¢-glucuronide." |
| Excretion | "Elimination of abacavir was quantified in a mass balance trial following administration of a 600-mg dose of 14 C-abacavir: 99% of the radioactivity was recovered, 1.2% was excreted in the urine as abacavir, 30% as the 5¢-carboxylic acid metabolite, 36% as the 5¢-glucuronide metabolite, and 15% as unidentified minor metabolites in the urine. Fecal elimination accounted for 16% of the dose." |

Source: [DailyMed: abacavir prescribing information, Cipla USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0d791375-e311-41f9-87b8-940657e6318c), label version 2020-12-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-abacavir-1 -->

<!-- review:begin nz-lsmpc-20261225-abacavir-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ziagen, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ZIAGEN is indicated in antiretroviral combination therapy for the treatment of Human Immunodeficiency Virus (HIV) infection in adults and children.

Source: [Ziagen — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/z/Ziagentab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 378038; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-abacavir-1 -->

## Safety Considerations

- **Drug Interactions**: 93 interactions are recorded. Those with a stated severity are Moderate: naltrexone and orlistat. Other recorded interacting drugs, with severity not classified, include metformin, morphine, omeprazole, pantoprazole, lansoprazole, prednisone, hydrocortisone, vancomycin and amphotericin B.
- **Conditions flagged for caution** (from compiled relationship data, not label text): liver failure, liver disease, fatty liver disease, kidney disease, pancreatitis, lactic acidosis, neutropenia, agranulocytosis, anaemia, myopathy and myositis, hypertriglyceridaemia, and obesity-related disorders.
- Abacavir is also known to carry an HLA-B*57:01-associated hypersensitivity risk.

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only supporting study is an in vitro susceptibility paper. SIV infection is an animal-model condition without a human clinical pathway, so the high score offers little actionable repurposing value for patients.

**To proceed, the following is needed:**
- Confirmation that abacavir-specific activity against SIV is reported in the cited study, plus any in vivo primate data
- A defined human clinical rationale, if any exists, for pursuing this indication
- Detailed mechanism-of-action data
- Package insert warnings and contraindications from Medsafe for the safety review

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Abacavir is listed as marketed in New Zealand" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-12-01; earlier version kept in the record) | [ChEMBL CHEMBL4303288 (abacavir sulfate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL4303288) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: abacavir prescribing information, Cipla USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0d791375-e311-41f9-87b8-940657e6318c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ziagen added as a quotation | Added a sourced section | [Ziagen — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/z/Ziagentab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

