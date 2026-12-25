---
layout: default
title: Lamivudine
parent: Model Prediction Only (L5)
nav_order: 256
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "LAMIVUDINE"
predicted_indications: ["feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter", "obsolete familial combined hyperlipidemia", "chronic hepatitis C virus infection"]
description: "Lamivudine: predicted new indication Feline acquired immunodeficiency syndrome (evidence level L5). In New Zealand: 8 Pharmac Schedule items"
---

# Lamivudine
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

## Lamivudine: Feline acquired immunodeficiency syndrome
{: .text-alpha }

## One-Sentence Summary

Lamivudine is a nucleoside reverse transcriptase inhibitor originally used to treat chronic hepatitis B virus infection and HIV/AIDS.
The TxGNN model predicts it may be effective for **feline acquired immunodeficiency syndrome (FIV infection in cats)**, supported by **0 clinical trials** and **3 publications** (two cohort studies in cats and one in vitro study). This is essentially a veterinary extension of an existing antiviral use, not a new human indication.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Feline acquired immunodeficiency syndrome |
| TxGNN Prediction Score | 0.9993 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (8 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 8 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for lamivudine: "Lamivudine is an antiretroviral agent. […] Lamivudine is a synthetic nucleoside analogue. Intracellularly, lamivudine is phosphorylated to its active 5′-triphosphate metabolite, lamivudine triphosphate (3TC-TP). The principal mode of action of 3TC-TP is inhibition of HIV-1 reverse transcriptase (RT) via DNA chain termination after incorporation of the nucleotide analogue." ([DailyMed: Epivir (lamivudine) prescribing information, ViiV Healthcare Company](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=89226149-47fa-4f7d-bb1f-1aa7034486b8), label version 2024-08-15; accessed 2026-11-19.) Based on known information, lamivudine is a nucleoside reverse transcriptase inhibitor (NRTI) that is active against HIV-1 reverse transcriptase and hepatitis B virus polymerase. Its efficacy in HIV and hepatitis B is established.

Feline immunodeficiency virus (FIV) is a lentivirus that causes an AIDS-like disease in cats. Its reverse transcriptase is structurally related to that of HIV, so NRTI activity is biologically plausible. Published veterinary studies have used lamivudine as part of combination regimens (for example with zidovudine) in naturally infected cats, and an in vitro study tested zidovudine, lamivudine and abacavir against FIV replication.

Because the human indication (HIV/AIDS) is already established, this prediction is best read as support for veterinary use rather than a new human therapy. The evidence comes from animal studies and is not human clinical evidence.

Other predictions for this drug were also reviewed and are weaker:
- **Simian immunodeficiency virus infection** (score 0.9993, L4): macaque studies support the mechanism but mainly mirror the existing HIV indication. Several retrieved papers are only tangentially related.
- **Chronic hepatitis C virus infection** (score 0.9911, L4): lamivudine has no established activity against HCV, which replicates through a different polymerase. The literature mostly reflects co-mention of HBV and HCV in general reviews, and direct-acting antivirals already treat HCV effectively.
- **A genetic neurodevelopmental disorder with ataxic gait** (0.9993) and **obsolete familial combined hyperlipidemia** (0.9963): computational predictions only, with no trials, no literature and no apparent mechanistic link.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [22816032](https://pubmed.ncbi.nlm.nih.gov/22816032/) | 2012 | Cohort | Viruses | Compared zidovudine alone, zidovudine + interferon-α, zidovudine + lamivudine, and zidovudine + valproic acid in naturally FIV-infected cats in the late asymptomatic stage, with one year of follow-up (clinical status, viral load, CD4+/CD8+ ratio) |
| [25855689](https://pubmed.ncbi.nlm.nih.gov/25855689/) | 2016 | Cohort | Journal of Feline Medicine and Surgery | Follow-up of long-term (5-6 years) antiretroviral therapy in FIV-infected cats, starting with zidovudine |
| [11684314](https://pubmed.ncbi.nlm.nih.gov/11684314/) | 2002 | Preclinical/Animal study | Antiviral Research | Combined zidovudine, lamivudine and abacavir suppressed FIV replication in vitro; supports the cat as a model for HIV drug combinations |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 474320 | 3TC | Lamivudine | Oral liq 10 mg per ml | Yes |
| 307696 | Zeffix | Lamivudine | Oral liq 5 mg per ml | Yes |
| 2399369 | Zetlam | Lamivudine | Tab 100 mg | Yes |
| 2638045 | Lamivudine Viatris | Lamivudine | Tab 150 mg | Yes |
| 2632365 | Abacavir/Lamivudine Viatris | Abacavir sulphate with lamivudine | Tab 600 mg with lamivudine 300 mg | Yes |
| 2674335 | Dovato | Dolutegravir with lamivudine | Tab 50 mg with lamivudine 300 mg | Yes |
| 2645300 | Lamivudine/Zidovudine Viatris | Zidovudine with lamivudine | Tab 300 mg with lamivudine 150 mg | Yes |
| 2724952 | Lamivudine/Zidovudine Viatris | Zidovudine with lamivudine | Tab 300 mg with lamivudine 150 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-lamivudine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for lamivudine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption and Bioavailability | "Absolute bioavailability in 12 adult subjects was 86% ± 16% (mean ± SD) for the 150 mg tablet and 87% ± 13% for the oral solution. After oral administration of 2 mg per kg twice a day to 9 adults with HIV-1, the peak serum lamivudine concentration (C max ) was 1.5 ± 0.5 mcg per mL (mean ± SD)." |
| Distribution | "The apparent volume of distribution after IV administration of lamivudine to 20 subjects was 1.3 ± 0.4 L per kg, suggesting that lamivudine distributes into extravascular spaces. Volume of distribution was independent of dose and did not correlate with body weight." |
| Metabolism | "Metabolism of lamivudine is a minor route of elimination. In humans, the only known metabolite of lamivudine is the trans-sulfoxide metabolite (approximately 5% of an oral dose after 12 hours)." |
| Elimination | "The majority of lamivudine is eliminated unchanged in urine by active organic cationic secretion. In 9 healthy subjects given a single 300 mg oral dose of lamivudine, renal clearance was 199.7 ± 56.9 mL per min (mean ± SD)." |

Source: [DailyMed: lamivudine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ba7ee31e-e8d4-4e17-b27a-d2ce69e3bb00), label version 2026-09-23; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-lamivudine-1 -->

<!-- review:begin nz-lsmpc-20261225-lamivudine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Zetlam, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ZETLAM is indicated for the treatment of adults and adolescents 12 years and older with chronic hepatitis B and evidence of hepatitis B virus (HBV) replication.

Source: [Zetlam — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/z/zetlamtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2399369; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-lamivudine-1 -->

## Safety Considerations

Package insert warnings and contraindications could not be retrieved. Please refer to the package insert for safety information.

<!-- review:begin nz-lic-20261106-lamivudine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All four licences are valid, and no approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lamivudine-1 -->

- **Conditions flagged in the knowledge graph (not label text)**: liver failure, liver disease, fatty liver disease, non-alcoholic steatohepatitis, kidney disease, pancreatitis, gallbladder disease, lactic acidosis, neutropenia, agranulocytosis, anaemia (including macrocytic anaemia), myopathy, myositis, dermatomyositis, hypertriglyceridemia, and obesity-related disorders. These should be checked against the official label before any use.
- **Drug Interactions**: 100 interactions were found in total. The moderate-level ones listed are lactitol, mannitol, naltrexone, orlistat and sorbitol. Other listed interactions (for example metformin, cimetidine, omeprazole, pantoprazole, morphine and vancomycin) have an unknown severity level.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction is supported only by small veterinary cohort studies and in vitro work, with no registered clinical trials. It does not represent a new human indication. In New Zealand, the safety review is blocked because package insert data are missing.

<!-- review:begin nz-lic-20261106-lamivudine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "In New Zealand, all four lamivudine licences are valid, and the safety review is blocked because package insert data are missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lamivudine-2 -->

**To proceed, the following is needed:**
- Download and parse the Medsafe package insert for warnings and contraindications (a blocking gap)
- Detailed mechanism of action data from DrugBank
- A decision on whether the veterinary use of an NRTI is in scope, since the evidence does not support a new human indication
- Controlled veterinary trials in FIV-infected cats if the veterinary direction is pursued

<!-- review:begin nz-lic-20261106-lamivudine-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Controlled veterinary trials in FIV-infected cats if the veterinary direction is pursued / Confirmation of the licensing status; all four New Zealand licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lamivudine-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All four licences are valid, and no approved indication text is available" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "all four lamivudine licences are valid, and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Confirmation of the licensing status; all four New Zealand licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Epivir (lamivudine) prescribing information, ViiV Healthcare Company](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=89226149-47fa-4f7d-bb1f-1aa7034486b8) |
| 2026-12-24 | Pharmacokinetics section added (Absorption and Bioavailability, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: lamivudine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ba7ee31e-e8d4-4e17-b27a-d2ce69e3bb00) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Zetlam added as a quotation | Added a sourced section | [Zetlam — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/z/zetlamtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

