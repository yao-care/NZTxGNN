---
layout: default
title: Cefazolin
parent: Model Prediction Only (L5)
nav_order: 88
evidence_level: L5
indication_count: 8
monitor_inn: "CEFAZOLIN"
predicted_indications: ["infectious otitis media", "bronchitis", "middle ear disease", "chronic otitis media", "suppurative otitis media", "otosalpingitis", "non-suppurative otitis media", "allergic otitis media"]
last_modified_at: 2026-11-24
description: "Cefazolin: predicted new indication infectious otitis media (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Cefazolin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Cefazolin: first-generation cephalosporin (bacterial cell wall synthesis inhibitor) → infectious otitis media
{: .text-alpha }

## One-Sentence Summary

Cefazolin is a first-generation cephalosporin antibiotic that acts against bacterial infections.
The TxGNN model predicts it may be effective for **infectious otitis media**, but there are **no registered clinical trials** and only **2 publications**, neither of which directly shows cefazolin alone is effective for this condition.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | infectious otitis media |
| TxGNN Prediction Score | 0.9944 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for cefazolin: "Cefazolin is an antibacterial drug. […] Cefazolin is a bactericidal agent that acts by inhibition of bacterial cell wall synthesis." ([DailyMed: Cefazolin (cefazolin sodium) prescribing information, Baxter Healthcare Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d91a8d13-99a0-4d87-88dc-71cbd37922b4), label version 2026-08-31; accessed 2026-11-19.) Based on known pharmacology, cefazolin is a first-generation cephalosporin that inhibits bacterial cell wall synthesis. It is active against Gram-positive organisms such as Staphylococcus and Streptococcus, which can be involved in bacterial ear infections.

The link is only partial. Cefazolin has limited coverage of Haemophilus influenzae and Moraxella catarrhalis, the key pathogens in otitis media. The high TxGNN score is a model prediction and does not by itself show clinical benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [39567876](https://pubmed.ncbi.nlm.nih.gov/39567876/) | 2025 | Case report/series | Ann Otol Rhinol Laryngol | Ceftazidime-cefazolin empiric combination therapy in paediatric Gradenigo syndrome, a rare complication of acute otitis media. It is combination therapy and does not show the effect of cefazolin alone. |
| [3742953](https://pubmed.ncbi.nlm.nih.gov/3742953/) | 1986 | Review | Clin Pharm | Management of Stevens-Johnson syndrome in a child who had otitis media. Not relevant to cefazolin efficacy in otitis media. |

No cited study directly addresses cefazolin for infectious otitis media, so the evidence level is L5 (model prediction only).

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2391317 | Cefazolin-AFT | Cefazolin | Inj 1 g vial | Yes |
| 2662876 | Cefazolin-AFT | Cefazolin | Inj 2 g vial | Yes |
| 2391325 | Cefazolin-AFT | Cefazolin | Inj 500 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-cefazolin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for cefazolin (listed in the United States as cefazolin sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Studies have shown that following intravenous administration of cefazolin to normal volunteers, mean serum concentrations peaked at approximately 185 mcg/mL and were approximately 4 mcg/mL at 8 hours for a 1 gram dose. The serum half-life for cefazolin is approximately 1.8 hours following IV administration. In a study of constant intravenous infusion with dosages of 3.5 mg/kg for 1 hour (approximately 250 mg) and 1.5 mg/kg the next 2 hours (approximately 100 mg) in healthy volunteers, cefazolin serum concentrations at the third hour were approximately 28 mcg/mL." |

Source: [DailyMed: cefazolin sodium prescribing information, B. Braun Medical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=17f8f038-c204-4dab-80d7-6f7ac41ddbec), label version 2025-03-10; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-cefazolin-1 -->

<!-- review:begin nz-lsmpc-20261225-cefazolin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Cefazolin-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Cefazolin-AFT is indicated in the treatment of the following serious infections due to susceptible organisms:
> Respiratory Tract Infection:
> Due to S. pneumoniae, Klebsiella sp, H. influenzae, Staph aureus (including penicillinase-producing strains), and Group A β-haemolytic streptococci.

Source: [Cefazolin-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/cefazolinAFTinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2391317; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-cefazolin-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction screening. Moderate-level interactions include the aminoglycosides kanamycin, neomycin and streptomycin, and picosulfuric acid. Other listed interactions have an unclassified severity (for example calcitriol, epinephrine, amphotericin B, mannitol, acetylsalicylic acid, amoxicillin, metformin and omeprazole).

Please refer to the package insert for other safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but there are no registered trials and no study showing that cefazolin alone works in infectious otitis media. Cefazolin also has gaps in coverage of the main otitis media pathogens.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Mechanism of action data
- Microbiological and clinical evidence of cefazolin activity against the usual otitis media pathogens
- Confirmation of current supply, since the recorded New Zealand licences need to be checked against the market status

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Cefazolin (cefazolin sodium) prescribing information, Baxter Healthcare Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d91a8d13-99a0-4d87-88dc-71cbd37922b4) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: cefazolin sodium prescribing information, B. Braun Medical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=17f8f038-c204-4dab-80d7-6f7ac41ddbec) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Cefazolin-AFT added as a quotation | Added a sourced section | [Cefazolin-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/cefazolinAFTinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

