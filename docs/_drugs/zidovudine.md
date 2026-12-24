---
layout: default
title: Zidovudine
parent: Model Prediction Only (L5)
nav_order: 485
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "ZIDOVUDINE"
predicted_indications: ["feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter", "obsolete familial combined hyperlipidemia"]
description: "Zidovudine: predicted new indication Feline acquired immunodeficiency syndrome (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Zidovudine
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

## Zidovudine: Feline acquired immunodeficiency syndrome
{: .text-alpha }

## One-Sentence Summary

Zidovudine is a nucleoside reverse transcriptase inhibitor, originally used to treat HIV infection and AIDS.
The TxGNN model's top-ranked prediction is **feline acquired immunodeficiency syndrome**, a veterinary indication supported by **19 publications** (all animal or veterinary studies) and **no registered clinical trials**.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Feline acquired immunodeficiency syndrome |
| TxGNN Prediction Score | 0.9996 |
| Evidence Level | L5 (animal and veterinary studies only; no human trials for this indication) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold (rank 1 is a veterinary research question; see the Conclusion for the human-relevant predictions) |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for zidovudine: "Zidovudine is an antiretroviral agent. […] Zidovudine is a synthetic nucleoside analogue. Intracellularly, zidovudine is phosphorylated to its active 5′-triphosphate metabolite, zidovudine triphosphate (ZDV-TP). The principal mode of action of ZDV-TP is inhibition of reverse transcriptase (RT) via DNA chain termination after incorporation of the nucleotide analogue." ([DailyMed: Retrovir (zidovudine) prescribing information, ViiV Healthcare Company](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6df09f15-b102-431c-adde-d7aeef6f5d84), label version 2024-11-13; accessed 2026-11-19.) Based on known information, zidovudine is a thymidine analogue that must be phosphorylated in lymphocytes before it acts. It inhibits the reverse transcriptase of HIV by chain termination, and its efficacy in HIV infection and AIDS is well established.

Feline immunodeficiency virus (FIV) is a lentivirus related to HIV and carries a reverse transcriptase that zidovudine can inhibit. In experimentally and naturally infected cats, zidovudine lowered plasma virus titres and in some studies produced clinical benefit. It did not prevent infection when given prophylactically. Toxicity, mainly anaemia, has also been documented in cats. The same logic applies to the second-ranked prediction, simian immunodeficiency virus infection, where macaque studies show reduced viral load and prolonged survival.

Both are animal models or veterinary conditions, so they are not directly applicable to human drug repurposing. The other two predictions are probably model artefacts: a rare neurodevelopmental disorder and an obsolete familial combined hyperlipidaemia term. Neither has any literature, clinical trials or plausible mechanism.

---

## Clinical Trial Evidence

The top-ranked prediction (feline AIDS) has no registered clinical trials.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00001011](https://clinicaltrials.gov/study/NCT00001011) | Phase 3 | Completed | 538 | Safety and efficacy of zidovudine in early AIDS related complex; evaluates HIV suppression and prevention of progression to AIDS |
| [NCT00000736](https://clinicaltrials.gov/study/NCT00000736) | Phase 3 | Completed | 3200 | Zidovudine in asymptomatic HIV infection; delay or prevention of AIDS/ARC, and comparison of a lower dose with the dose used in AIDS and severe ARC |
| [NCT00001022](https://clinicaltrials.gov/study/NCT00001022) | Phase 3 | Completed | 1200 | AZT alone vs AZT plus didanosine vs AZT plus zalcitabine for delaying AIDS-related conditions |
| [NCT00002124](https://clinicaltrials.gov/study/NCT00002124) | Phase 3 | Completed | 1250 | Three doses of delavirdine plus zidovudine vs zidovudine alone in HIV-1 infection |
| [NCT00000625](https://clinicaltrials.gov/study/NCT00000625) | Phase 2 | Completed | 2100 | Monotherapy vs combination nucleoside analogue therapy (AZT, ddI, ddC) in disease progression |
| [NCT00000803](https://clinicaltrials.gov/study/NCT00000803) | Phase 2 | Completed | 471 | Delavirdine with AZT and/or ddI vs AZT/ddI; safety and anti-HIV activity |
| [NCT00002238](https://clinicaltrials.gov/study/NCT00002238) | Phase 3 | Completed | Not reported | Interferon beta (Betaseron) in AIDS and advanced ARC patients on reduced-dose AZT |
| [NCT00002326](https://clinicaltrials.gov/study/NCT00002326) | Phase 1 | Completed | 20 | Safety, tolerance and pharmacokinetics of AZT plus adefovir (PMEA) |
| [NCT00000960](https://clinicaltrials.gov/study/NCT00000960) | Phase 3 | Completed | 1496 | Oral zidovudine in pregnant HIV-infected women and their infants to reduce mother-to-child transmission (relevant to the congenital HIV prediction) |
| [NCT00002117](https://clinicaltrials.gov/study/NCT00002117) | Phase 3 | Completed | 528 | Alternative ddC and AZT combination schedules in HIV infection |

---

## Literature Evidence

**Feline AIDS (rank 1, veterinary):**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7688949](https://pubmed.ncbi.nlm.nih.gov/7688949/) | 1993 | Animal study | Archives of Virology | Zidovudine lowered plasma FIV titres at 2 weeks but did not prevent infection and the effect was not maintained |
| [22816032](https://pubmed.ncbi.nlm.nih.gov/22816032/) | 2012 | Veterinary clinical study | Viruses | Zidovudine alone or combined with interferon, lamivudine or valproic acid in naturally FIV-infected cats over one year |
| [8381867](https://pubmed.ncbi.nlm.nih.gov/8381867/) | 1993 | Animal study | J Acquir Immune Defic Syndr | Prophylactic zidovudine prevented early viraemia and lymphocyte decline but not primary infection |
| [2178336](https://pubmed.ncbi.nlm.nih.gov/2178336/) | 1990 | Animal study | Antimicrob Agents Chemother | Interferon alpha plus zidovudine vs zidovudine alone in presymptomatic FeLV-induced immunodeficiency |
| [2163339](https://pubmed.ncbi.nlm.nih.gov/2163339/) | 1990 | Animal toxicity study | Fundam Appl Toxicol | Dose-dependent zidovudine toxicity in FeLV-infected cats |
| [8820595](https://pubmed.ncbi.nlm.nih.gov/8820595/) | 1995 | Review | Semin Vet Med Surg (Small Anim) | Management of retrovirus-infected cats, including zidovudine |

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2677429](https://pubmed.ncbi.nlm.nih.gov/2677429/) | 1989 | Clinical study | JAMA | Prolonged zidovudine therapy in 229 AIDS/ARC patients; 12-month survival 84.5% in the original treatment group |
| [1777174](https://pubmed.ncbi.nlm.nih.gov/1777174/) | 1991 | Double-blind trial | AIDS | Zidovudine with or without acyclovir in 199 ARC patients |
| [2191113](https://pubmed.ncbi.nlm.nih.gov/2191113/) | 1990 | Placebo-controlled trial | J Acquir Immune Defic Syndr | Quality of life; at 1 year, 1 death in the zidovudine group vs 10 in the placebo group |
| [7693435](https://pubmed.ncbi.nlm.nih.gov/7693435/) | 1993 | Review | Drugs | Zidovudine delays progression to AIDS and ARC, reduces opportunistic infections and improves survival |
| [2201071](https://pubmed.ncbi.nlm.nih.gov/2201071/) | 1990 | Review | Rev Infect Dis | Zidovudine intolerance, mainly time- and dose-dependent haematologic toxicity |

**Congenital HIV (rank 6, human):**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7913986](https://pubmed.ncbi.nlm.nih.gov/7913986/) | 1994 | Guideline | MMWR Recomm Rep | USPHS recommendations: zidovudine in pregnant women and newborns reduced perinatal transmission by about two-thirds |
| [28537936](https://pubmed.ncbi.nlm.nih.gov/28537936/) | 2017 | Cohort/safety study | AIDS | Inconsistent evidence that zidovudine in pregnancy increases congenital malformations |
| [29912896](https://pubmed.ncbi.nlm.nih.gov/29912896/) | 2018 | Systematic review and network meta-analysis | PLoS One | Comparative safety and effectiveness of perinatal antiretroviral therapies |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 552666 | Retrovir | Zidovudine | Cap 100 mg | Yes |
| 818682 | Retrovir | Zidovudine | Oral liq 10 mg per ml | Yes |
| 2645300 | Lamivudine/Zidovudine Viatris | Zidovudine with lamivudine | Tab 300 mg with lamivudine 150 mg | Yes |
| 2724952 | Lamivudine/Zidovudine Viatris | Zidovudine with lamivudine | Tab 300 mg with lamivudine 150 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Not an antineoplastic; antiretroviral nucleoside analogue with known haematologic and mitochondrial toxicity |
| Myelosuppression Risk | Medium to high; anaemia and neutropenia are documented and are dose- and time-dependent |
| Emetogenicity Classification | Low to medium |
| Monitoring Items | Full blood count with differential, liver and renal function, creatine kinase, lactate |
| Handling Protection | Please refer to the package insert warnings and precautions |

---

<!-- review:begin nz-pk-20261224-zidovudine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for zidovudine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption and Bioavailability | "Following IV dosing, dose-independent kinetics was observed over the range of 1 to 5 mg per kg. The mean steady-state peak and trough concentrations of zidovudine at 2.5 mg per kg every 4 hours were 1.1 and 0.1 mcg per mL, respectively." |
| Distribution | "The apparent volume of distribution of zidovudine, is 1.6 ± 0.6 L per kg (Table 7); and binding to plasma protein is low (less than 38%)." |
| Metabolism and Elimination | "Zidovudine is primarily eliminated by hepatic metabolism. The major metabolite of zidovudine is GZDV." |

Source: [DailyMed: zidovudine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7c8ddef-005d-4f1c-8c1a-ea84044ab4d4), label version 2026-10-08; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-zidovudine-1 -->

## Safety Considerations

- **Contraindications (associations only, not label text)**: liver failure, liver disease, fatty liver disease, non-alcoholic steatohepatitis, kidney disease, pancreatitis, gallbladder disease, myopathy and other muscle disease (including myositis and dermatomyositis), neutropenia, agranulocytosis, anaemia (including macrocytic anaemia), lactic acidosis, hypertriglyceridemia, obesity disorders, familial periodic paralysis, pyoureter.
- **Drug Interactions**: 100 interactions are recorded. The main ones listed are:
  - Moderate: amphotericin B (including the cholesteryl sulfate and lipid complex forms), corticosteroids (betamethasone, budesonide, dexamethasone, hydrocortisone, prednisolone, prednisone, triamcinolone), naltrexone, rosuvastatin, simvastatin, orlistat.
  - Minor: cimetidine, clarithromycin.
  - Unclassified: pantoprazole, morphine, metformin, omeprazole.
- **Evidence of toxicity in the literature**: haematologic toxicity (anaemia, leukopenia), and in cats, dose-dependent toxicity. For pregnancy, malformation evidence is inconsistent.

Package insert warnings and contraindications are not available in the data compiled for this report. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold** for the top-ranked prediction (feline AIDS) and for the unsupported predictions (rank 3 and rank 4). **Proceed with Guardrails** applies only to ranks 5 and 6, which are confirmations of the established HIV use.

**Rationale:**
- The top prediction is a veterinary indication with animal evidence only, so it does not support human repurposing. The neurodevelopmental disorder and the obsolete hyperlipidaemia term have no evidence and no plausible mechanism, and zidovudine is more often linked to dyslipidaemia than to its treatment.
- Zidovudine is now used within combination regimens.

<!-- review:begin nz-lic-20261106-zidovudine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Zidovudine is now used within combination regimens, and it is marketed in New Zealand with 2 valid licences out of 2." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-zidovudine-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications (from Medsafe) to complete safety screening
- Detailed mechanism of action data (from DrugBank)
- Verification of current availability in New Zealand
- For any HIV-related use: a monitoring plan for haematologic toxicity, myopathy and lactic acidosis, and a review of the 100 recorded interactions
- For a veterinary pathway, if pursued: a separate veterinary regulatory and toxicity assessment

<!-- review:begin nz-lic-20261106-zidovudine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Verification of current availability in New Zealand, given the cancelled licences" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-zidovudine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "and it is marketed in New Zealand with 2 valid licences out of 2" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Retrovir (zidovudine) prescribing information, ViiV Healthcare Company](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6df09f15-b102-431c-adde-d7aeef6f5d84) |
| 2026-12-24 | Pharmacokinetics section added (Absorption and Bioavailability, Distribution, Metabolism and Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: zidovudine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7c8ddef-005d-4f1c-8c1a-ea84044ab4d4) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

