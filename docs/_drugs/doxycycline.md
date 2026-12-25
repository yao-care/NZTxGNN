---
layout: default
title: Doxycycline
parent: Model Prediction Only (L5)
nav_order: 168
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "DOXYCYCLINE"
predicted_indications: ["punctate epithelial keratoconjunctivitis", "otitis externa", "postinfectious vasculitis", "post-bacterial disorder", "post-infectious syndrome", "infective urethral stricture", "Chagas cardiomyopathy", "infection-related hemolytic uremic syndrome", "exposure keratitis", "chronic gingivitis"]
description: "Doxycycline: predicted new indication Punctate epithelial keratoconjunctivitis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Doxycycline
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

## Doxycycline: Punctate epithelial keratoconjunctivitis
{: .text-alpha }

## One-Sentence Summary

Doxycycline is a tetracycline antibiotic originally used for bacterial infections such as bronchitis, acne, bacterial pneumonia, anthrax, gonorrhea and chlamydia-type infections.
The TxGNN model's top-ranked prediction is **punctate epithelial keratoconjunctivitis**, but for this indication there are **0 clinical trials** and only **1 publication** (a 1992 case report), so the evidence is very weak.
Among the other predicted indications, **chronic gingivitis** has the most literature support (about 20 publications, many on locally delivered or subantimicrobial-dose doxycycline in periodontitis), and **post-bacterial disorder** has the most trial activity (11 trials, mostly STI prophylaxis).

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Punctate epithelial keratoconjunctivitis |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for doxycycline: "Doxycycline inhibits bacterial protein synthesis by binding to the 30S ribosomal subunit. Doxycycline has bacteriostatic activity against a broad range of Gram-positive and Gram-negative bacteria." ([DailyMed: Doxycyclate Hyclate (doxycycline hyclate) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4dc319c1-b7ef-40e4-9e66-fb24cfdefea8), label version 2026-07-09; accessed 2026-11-19.) Doxycycline is a tetracycline-class antibiotic. It is active against *Chlamydia trachomatis* and many other bacteria, and it also has anti-inflammatory and matrix metalloproteinase (MMP)-inhibiting effects, which are relevant to the ocular surface.

The link to punctate epithelial keratoconjunctivitis is indirect. The only publication is a 1992 report of two patients who developed persistent punctate keratitis after chlamydial follicular conjunctivitis had been treated with tetracycline or doxycycline. It does not test doxycycline as a treatment for this condition. The prediction should therefore be seen as a hypothesis, not as supported efficacy.

For context, the other predicted indications differ in strength:
- **Chronic gingivitis** (L2): MMP inhibition and antibacterial activity against periodontal pathogens are supported by many studies of local and subantimicrobial-dose doxycycline as an adjunct to scaling and root planing. However, most of this work is in periodontitis, not gingivitis alone.
- **Post-bacterial disorder** (L1 as scored): the trials are mainly prophylaxis against new STIs, so the match to a post-infectious disorder is indirect.
- **Others** (otitis externa, postinfectious vasculitis, infective urethral stricture, Chagas cardiomyopathy, exposure keratitis): evidence is limited to veterinary studies, case reports or negative preclinical data. For infection-related hemolytic uremic syndrome there is no evidence at all, and antibiotics are generally avoided in STEC-associated HUS.

## Clinical Trial Evidence

Currently no related clinical trials registered for punctate epithelial keratoconjunctivitis.

For reference, the trials below were identified for the fourth-ranked prediction, **post-bacterial disorder**. They mostly test prevention of new infections, not treatment of a post-infectious disorder.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04050540](https://clinicaltrials.gov/study/NCT04050540) | Phase 4 | Completed | 449 | Doxycycline post-exposure prophylaxis (PEP) to reduce bacterial STIs in Kenyan women using HIV PrEP |
| [NCT03980223](https://clinicaltrials.gov/study/NCT03980223) | Phase 4 | Completed | 641 | Doxycycline PEP to reduce gonorrhea, chlamydia and syphilis in PrEP users and men with HIV who have sex with men |
| [NCT00237016](https://clinicaltrials.gov/study/NCT00237016) | Phase 2/3 | Completed | 140 | Double-blind, placebo-controlled post-exposure doxycycline to prevent tick-borne relapsing fever |
| [NCT00351273](https://clinicaltrials.gov/study/NCT00351273) | Phase 3 | Completed | 42 | Six months of combination antibiotics for chlamydia-induced reactive arthritis |
| [NCT01207739](https://clinicaltrials.gov/study/NCT01207739) | Phase 4 | Completed | 280 | Prolonged oral antibiotic strategies for persistent Lyme disease after IV ceftriaxone |
| [NCT04762134](https://clinicaltrials.gov/study/NCT04762134) | N/A | Recruiting | 560 | Randomized trial of doxycycline chemoprophylaxis for STIs in gay, bisexual and other men who have sex with men |
| [NCT06188442](https://clinicaltrials.gov/study/NCT06188442) | Phase 4 | Active, not recruiting | 300 | On-demand doxycycline PrEP versus PEP for preventing STIs in men who have sex with men |
| [NCT07397403](https://clinicaltrials.gov/study/NCT07397403) | Phase 4 | Recruiting | 400 | Efficacy and safety of doxycycline PEP in men who have sex with men in Bangkok |
| [NCT06468462](https://clinicaltrials.gov/study/NCT06468462) | Phase 4 | Recruiting | 2900 | WHO-recommended periodic presumptive treatment versus doxycycline PEP for STI control in Kenya |
| [NCT06069141](https://clinicaltrials.gov/study/NCT06069141) | N/A | Recruiting | 688 | Benzathine penicillin G with or without doxycycline for early syphilis in people living with HIV |

<!-- review:begin nz-ct-20261224-doxycycline-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name doxycycline and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| post-bacterial disorder | [NCT06468462](https://clinicaltrials.gov/study/NCT06468462) | Phase 4 | Recruiting | 2900 | 2025-10-29 | 2029-04-30 |
| post-bacterial disorder | [NCT03980223](https://clinicaltrials.gov/study/NCT03980223) | Phase 4 | Completed | 641 | 2019-11-26 | 2023-06-12 |
| post-bacterial disorder | [NCT04050540](https://clinicaltrials.gov/study/NCT04050540) | Phase 4 | Completed | 449 | 2020-02-05 | 2022-10-30 |
| post-bacterial disorder | [NCT07397403](https://clinicaltrials.gov/study/NCT07397403) | Phase 4 | Recruiting | 400 | 2025-10-06 | 2027-05-31 |
| post-bacterial disorder | [NCT06188442](https://clinicaltrials.gov/study/NCT06188442) | Phase 4 | Active Not Recruiting | 300 | 2025-03-29 | 2028-12 |
| post-bacterial disorder | [NCT00237016](https://clinicaltrials.gov/study/NCT00237016) | Phase 2/3 | Completed | 140 | 2002-04 | 2003-04 |
| post-bacterial disorder | [NCT04067011](https://clinicaltrials.gov/study/NCT04067011) | Phase 2 | Completed | 210 | 2019-08-12 | 2020-03-19 |
| post-bacterial disorder | [NCT06069141](https://clinicaltrials.gov/study/NCT06069141) | Not applicable | Recruiting | 688 | 2024-01-01 | 2028-12-31 |
| post-bacterial disorder | [NCT04762134](https://clinicaltrials.gov/study/NCT04762134) | Not applicable | Recruiting | 560 | 2023-06-02 | 2027-06-30 |
| post-bacterial disorder | [NCT07500415](https://clinicaltrials.gov/study/NCT07500415) | Not applicable | Recruiting | 200 | 2025-10-28 | 2028-05 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 10 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-doxycycline-1 -->

## Literature Evidence

For the top-ranked indication, punctate epithelial keratoconjunctivitis, only one publication was found:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [1424659](https://pubmed.ncbi.nlm.nih.gov/1424659/) | 1992 | Case report | Cornea | Two patients developed recurrent punctate epithelial keratitis after chlamydial follicular conjunctivitis was treated with tetracycline or doxycycline |

For reference, the strongest literature belongs to **chronic gingivitis** (mostly periodontitis studies):

<!-- review:begin nz-lic-20261106-doxycycline-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Doxycycline is marketed in New Zealand, with 1 valid licence out of 1 in the data compiled for this report." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-doxycycline-1 -->

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [20461319](https://pubmed.ncbi.nlm.nih.gov/20461319/) | 2010 | RCT | J Contemp Dent Pract | Subantimicrobial-dose doxycycline plus scaling and root planing in chronic periodontitis with diabetes |
| [15562917](https://pubmed.ncbi.nlm.nih.gov/15562917/) | 2004 | RCT | J Periodontol | Low-dose doxycycline with non-surgical therapy, double-blind placebo-controlled, assessing clinical parameters and a gingival fluid marker |
| [35890542](https://pubmed.ncbi.nlm.nih.gov/35890542/) | 2022 | RCT | Polymers | Lemongrass gel versus 10% doxycycline hyclate gel as adjunct to scaling and root planing |
| [39926939](https://pubmed.ncbi.nlm.nih.gov/39926939/) | 2024 | RCT | J Pharm Bioallied Sci | 1% alendronate gel versus 10% doxycycline gel as adjunct to scaling and root planing |
| [18166090](https://pubmed.ncbi.nlm.nih.gov/18166090/) | 2008 | RCT | J Periodontol | Combined host modulation and topical antimicrobial therapy in moderate to severe periodontitis |
| [15088885](https://pubmed.ncbi.nlm.nih.gov/15088885/) | 2004 | Clinical study | J Periodontol | Locally delivered 10% doxycycline with scaling and root planing in smokers |
| [22180217](https://pubmed.ncbi.nlm.nih.gov/22180217/) | 2012 | Clinical study | J Investig Clin Dent | Locally delivered doxycycline microspheres in chronic localized periodontitis |
| [14971246](https://pubmed.ncbi.nlm.nih.gov/14971246/) | 2003 | Systematic review | Ann Periodontol | Host modulation with antiproteinase, anti-inflammatory and bone-sparing agents in periodontitis |
| [39391608](https://pubmed.ncbi.nlm.nih.gov/39391608/) | 2024 | Review | Front Microbiol | Periodontitis etiology and conventional and emerging treatments |
| [24738589](https://pubmed.ncbi.nlm.nih.gov/24738589/) | 2014 | Review | Periodontol 2000 | Treatment of aggressive periodontitis |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2545136 | Doxine | Doxycycline | Tab 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-doxycycline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for doxycycline (listed in the United States as doxycycline hyclate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Doxycycline is virtually completely absorbed after oral administration." |
| Elimination | "Tetracyclines are concentrated in bile by the liver and excreted in the urine and feces at high concentrations and in a biologically active form. Excretion of doxycycline by the kidney is about 40%/72 hours in individuals with a creatinine clearance of about 75 mL/min." |

Source: [DailyMed: doxycycline hyclate prescribing information, Alembic Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=44ac5de1-c0c6-4d58-9a49-b2dae60ea921), label version 2023-04-10; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-doxycycline-1 -->

<!-- review:begin nz-lsmpc-20261225-doxycycline-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Doxine, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Doxycycline is indicated in the treatment of uncomplicated chest, urethral, endocervical or rectal infections in adults caused by susceptible organisms (see section 5.1) as shown by culture and sensitivity testing. It may also be a useful adjunct to amoebicides in acute intestinal amoebiasis and has a place as adjunctive therapy in severe acne.

Source: [Doxine — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Doxinetab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2545136; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-doxycycline-1 -->

## Safety Considerations

- **Contraindications (TxGNN model (deep learning) associations, not label text; they may reflect similarities the model learned between related diseases, not biological evidence)**: *Clostridium difficile* colitis, perinatal necrotizing enterocolitis, and dyskinesia of the oesophagus.
- **Drug Interactions**: 100 interactions were identified; the 20 reviewed include these main ones:
  - **Major**: isotretinoin, acitretin, aminolevulinic acid (systemic).
  - **Moderate**: aluminium hydroxide, aminophylline, amobarbital, amoxicillin, ampicillin, anisindione, atracurium, attapulgite, balsalazide, bedaquiline, and others.
  - **Minor**: acetazolamide, amiloride, bendroflumethiazide.
- **Other indication-specific concerns**: tetracyclines showed cytotoxicity in human tympanic membrane fibroblasts in vitro, a concern for topical ear use. Resistance (notably in gonorrhea and *Staphylococcus aureus*) is a concern for prophylaxis use.

Package insert warnings and contraindications are not available in the data compiled for this report; please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The most promising alternative, chronic gingivitis (L2, "Proceed with Guardrails" in the underlying scoring), has a stronger evidence base, but it is mostly from periodontitis studies and needs confirmation for gingivitis itself.

**To proceed, the following is needed:**
- Package insert warnings, contraindications and approved indications, which are blocking for safety screening.
- Detailed mechanism-of-action data.
- For punctate epithelial keratoconjunctivitis: controlled studies of doxycycline in ocular surface disease, and a decision on route (oral versus topical ocular).
- For chronic gingivitis: confirmation that the periodontitis evidence applies to gingivitis, with use as an adjunct to mechanical therapy and local or subantimicrobial dosing to limit resistance.
- A decision on which predicted indication to prioritise, and whether a New Zealand licence would need to be re-established.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Doxycycline is marketed in New Zealand, with 1 valid licence out of 1 in the data compiled for this report" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Doxycyclate Hyclate (doxycycline hyclate) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4dc319c1-b7ef-40e4-9e66-fb24cfdefea8) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: doxycycline hyclate prescribing information, Alembic Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=44ac5de1-c0c6-4d58-9a49-b2dae60ea921) |
| 2026-12-24 | Registered trials for the predicted indications listed (10 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Doxine added as a quotation | Added a sourced section | [Doxine — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Doxinetab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

