---
layout: default
title: Vancomycin
parent: Model Prediction Only (L5)
nav_order: 476
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Vancomycin: predicted new indication Diffuse scleroderma (evidence level L5). Approved use: Clostridium difficile colitis, staphylococcal infections…"
monitor_inn: "VANCOMYCIN"
predicted_indications: ["diffuse scleroderma", "paratyphoid fever", "salmonellosis", "congenital analbuminemia", "polyclonal hyperviscosity syndrome", "hyperamylasemia", "typhoid fever", "blood group incompatibility", "streptococcal pneumonia", "premalignant hematological system disease"]
---

# Vancomycin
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

## Vancomycin: From Clostridium difficile Colitis to Diffuse Scleroderma
{: .text-alpha }

## One-Sentence Summary

Vancomycin is a glycopeptide antibiotic, originally used for Gram-positive bacterial infections such as *Clostridium difficile* colitis, staphylococcal infections and endocarditis.
The TxGNN model (deep learning) predicts it may be effective for **diffuse scleroderma**, but there are **0 clinical trials** and only **1 unrelated case report** behind this prediction. The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Clostridium difficile colitis, staphylococcal infections, endocarditis, bacterial arthritis, staphylococcal pneumonia (the regulatory record contains no approved indication text) |
| Predicted New Indication | Diffuse scleroderma |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for vancomycin: "Vancomycin is an antibacterial drug. […] The bactericidal action of vancomycin results primarily from inhibition of cell-wall biosynthesis. In addition, vancomycin alters bacterial-cell-membrane permeability and RNA synthesis." ([DailyMed: Tyzavan (vancomycin) prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=72e9c5e2-07cc-4a8b-ba64-b2e7619ea560), label version 2026-08-19; accessed 2026-11-19.) Vancomycin is known to be a glycopeptide antibiotic that inhibits bacterial cell wall synthesis by binding D-Ala-D-Ala. Its efficacy in Gram-positive infections is well established.

Diffuse scleroderma is an autoimmune, fibrotic disease, not a bacterial infection. No plausible mechanistic link between vancomycin and this condition could be identified. The only retrieved paper is a case report of erythroderma with sepsis and eosinophilia, which is not about scleroderma treatment. The high TxGNN score is likely a TxGNN model (deep learning) artifact rather than a true therapeutic signal.

For context, among the other top-ranked predictions only **streptococcal pneumonia** (rank 9) is biologically plausible, because the pathogen is Gram-positive. Vancomycin is already used for penicillin-resistant pneumococcal infection, so this is closer to an existing use than to true repurposing. The Gram-negative targets (paratyphoid fever, typhoid fever, salmonellosis) are implausible because vancomycin cannot penetrate the Gram-negative outer membrane. The remaining predictions (congenital analbuminemia, polyclonal hyperviscosity syndrome, hyperamylasemia, blood group incompatibility, premalignant hematological system disease) have no mechanistic rationale.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31541072](https://pubmed.ncbi.nlm.nih.gov/31541072/) | 2019 | Case report | The American Journal of Case Reports | A 56-year-old man with diffuse exfoliative rash, sepsis and eosinophilia (erythroderma). It does not address scleroderma treatment. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2696282 | Vancomycin Viatris | Vancomycin | Inj 500 mg vial | Yes |
| 2706113 | Vancomycin Viatris | Vancomycin | Inj 500 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-vancomycin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for vancomycin (listed in the United States as vancomycin hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Vancomycin is poorly absorbed after oral administration. During multiple dosing of 250 mg every 8 hours for 7 doses, fecal concentrations of vancomycin in volunteers exceeded 100 mg/kg in the majority of samples." |
| Distribution | "The volume of distribution ranges from 0.3 to 0.43 L/kg after intravenous administration. Vancomycin is approximately 55% serum protein bound as measured by ultrafiltration at vancomycin serum concentrations of 10 to 100 mcg/mL." |
| Elimination | "Mean plasma clearance is about 0.058 L/kg/h, and mean renal clearance is about 0.048 L/kg/h. The mean elimination half-life of vancomycin from plasma is 4 to 6 hours in subjects with normal renal function." |
| Metabolism | "There is no apparent metabolism of vancomycin." |
| Excretion | "In the first 24 hours after intravenous administration, about 75% of an administered dose of vancomycin is excreted in urine by glomerular filtration. Renal impairment slows excretion of vancomycin." |

Source: [DailyMed: vancomycin hydrochloride prescribing information, Avenacy, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c757e65b-ca6f-4c00-afe2-025962b43d31), label version 2026-07-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-vancomycin-1 -->

<!-- review:begin nz-lsmpc-20261225-vancomycin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vancomycin Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Vancomycin hydrochloride is indicated for potentially life-threatening infections which cannot be treated with another effective, less toxic antimicrobial medication, including the penicillins and cephalosporins.
> Vancomycin hydrochloride is useful in therapy of severe staphylococcal (including methicillin resistant staphylococcal) infections in patients who cannot receive or who have failed to respond to the penicillins and cephalosporins or who have infections with staphylococci that are resistant to other antibiotics. Once sensitivity data are available, therapy should be adjusted accordingly.

Source: [Vancomycin Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/VancomycinViatrisInf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2696282; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-vancomycin-1 -->

## Safety Considerations

- **Contraindication-related diseases (from the knowledge graph, not package insert text)**: kidney disease, pyoureter, neutropenia, agranulocytosis, hearing disorder, auditory system disease.
- **Drug Interactions**: 100 interactions were identified, and 20 are shown in the compiled data.
  - **Major**: human immunoglobulin G (intravenous), human botulinum neurotoxin A/B immune globulin, and Vibrio cholerae CVD 103-HgR live vaccine.
  - **Moderate (examples)**: ketorolac, ibuprofen, diclofenac, celecoxib, amphotericin B, amikacin, capreomycin, carboplatin, bacitracin, metformin, estradiol, ethinylestradiol, mesalazine, balsalazide, ibandronate and cholestyramine. Many of these combinations involve additive nephrotoxicity or ototoxicity, which is consistent with the kidney and hearing concerns above.

Package insert warnings and contraindications were not available. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for diffuse scleroderma rests on a model score alone. There are no clinical trials, the single paper is an unrelated case report, and there is no plausible mechanism.

<!-- review:begin nz-lic-20261106-vancomycin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no clinical trials, the single paper is an unrelated case report, and there is no plausible mechanism. The only authorization in New Zealand has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-vancomycin-1 -->

**To proceed, the following is needed:**
- Mechanism of action data and a credible rationale linking vancomycin to fibrotic or autoimmune pathways (none is currently apparent)
- Package insert warnings and contraindications from Medsafe
- Any preclinical or clinical evidence in scleroderma
- If an infection-related use is of interest, evaluate **streptococcal pneumonia** as a separate, more plausible research question. It is closer to an existing use, and the current market status would need to be addressed.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The only authorization in New Zealand has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tyzavan (vancomycin) prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=72e9c5e2-07cc-4a8b-ba64-b2e7619ea560) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: vancomycin hydrochloride prescribing information, Avenacy, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c757e65b-ca6f-4c00-afe2-025962b43d31) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vancomycin Viatris added as a quotation | Added a sourced section | [Vancomycin Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/VancomycinViatrisInf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

