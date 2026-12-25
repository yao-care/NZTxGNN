---
layout: default
title: Ritonavir
parent: Model Prediction Only (L5)
nav_order: 408
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "RITONAVIR"
predicted_indications: ["feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter"]
description: "Ritonavir: predicted new indication Feline acquired immunodeficiency syndrome (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Ritonavir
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

## Ritonavir: Feline acquired immunodeficiency syndrome
{: .text-alpha }

## One-Sentence Summary

Ritonavir is an HIV-1 protease inhibitor and pharmacokinetic booster, originally used to treat HIV infection/AIDS and hepatitis C virus infection.
The TxGNN model predicts it may be effective for **feline acquired immunodeficiency syndrome**, but the data compiled for this report contain **no clinical trials and no publications** for this indication, so the prediction rests on model output and mechanistic reasoning alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Feline acquired immunodeficiency syndrome |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Ritonavir is an HIV-1 protease inhibitor that is also widely used as a CYP3A4 inhibitor to boost the exposure of other antiviral drugs. This description relies on general pharmacological knowledge. According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for ritonavir: "Ritonavir is an antiretroviral drug. […] Ritonavir is a peptidomimetic inhibitor of the HIV-1 protease. Inhibition of HIV protease renders the enzyme incapable of processing the Gag-Pol polyprotein precursor which leads to production of non-infectious immature HIV particles." ([DailyMed: Norvir (ritonavir) prescribing information, AbbVie Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2849298e-de6e-47bb-8194-56e075b33fc3), label version 2026-07-23; accessed 2026-11-19.)

Feline immunodeficiency virus (FIV) is a lentivirus, like HIV, and has a protease with similarity to the HIV-1 enzyme. This offers a plausible mechanistic rationale. The very high TxGNN score probably reflects the drug's similarity to approved HIV/AIDS use. However, the link cannot be verified: no trials or publications were retrieved for this indication.

Note also that two other predictions were returned and are weaker or only indirectly supported:
- **Simian immunodeficiency virus (SIV) infection** (score 0.9992, evidence level L4): this is mainly a non-human primate model of HIV, so it is useful as a research model rather than as a separate repurposing target.
- **A rare neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter** (score 0.9992, L5): no plausible mechanistic link is evident, and the score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

No literature was found for the top-ranked prediction (feline acquired immunodeficiency syndrome). For the second prediction (SIV infection), the following preclinical and indirect publications were retrieved. They are shown for context only:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12709355](https://pubmed.ncbi.nlm.nih.gov/12709355/) | 2003 | In vitro | Antimicrob Agents Chemother | SIVmac239 was inhibited by ritonavir (EC50 about 13 nM), comparable to HIV-1 (about 25 nM) |
| [15040537](https://pubmed.ncbi.nlm.nih.gov/15040537/) | 2004 | In vitro | Antivir Ther | Antiviral activity of approved drugs against HIV-2, SIV and SHIV strains, relevant to treatment and post-exposure prophylaxis |
| [16973590](https://pubmed.ncbi.nlm.nih.gov/16973590/) | 2006 | Animal study (macaques) | J Virol | Rapid viral decay in SIV-infected macaques given quadruple antiretroviral therapy |
| [22737073](https://pubmed.ncbi.nlm.nih.gov/22737073/) | 2012 | Animal study (macaques) | PLoS Pathog | Highly intensified ART produced long-term viral suppression in a simian AIDS model |
| [12951220](https://pubmed.ncbi.nlm.nih.gov/12951220/) | 2003 | Animal study (macaques) | J Virol Methods | Oral AZT, 3TC and lopinavir/ritonavir in SHIV-infected macaques; effect on the CD8 subset |
| [25033210](https://pubmed.ncbi.nlm.nih.gov/25033210/) | 2014 | Animal study (macaques) | PLoS One | Suppressive cART plus the HDAC inhibitor SAHA in SIV-infected rhesus macaques |
| [34903055](https://pubmed.ncbi.nlm.nih.gov/34903055/) | 2021 | Review / preclinical | mBio | Lentiviral infection persists in the brain despite effective ART |

These studies are indirect: most test multi-drug regimens, so ritonavir's specific contribution is unconfirmed.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2379317 | Norvir | Ritonavir | Tab 100 mg | Yes |
| 2613549 | Lopinavir/Ritonavir Mylan | Lopinavir with ritonavir | Tab 200 mg with ritonavir 50 mg | Yes |
| 2711613 | Paxlovid | Nirmatrelvir with ritonavir | Tab 150 mg with ritonavir 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-ritonavir-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Norvir, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ritonavir is indicated as a pharmacokinetic enhancer of co-administered protease inhibitors as part of antiretroviral combination therapy for the treatment of adults and children aged 12 years and older with HIV-1 infection.

Source: [Norvir — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/norvirtaboralsolnNewPresentation.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2379317; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ritonavir-1 -->

## Cytotoxicity

Ritonavir is an antiviral and not an antineoplastic drug, so this section does not apply.

<!-- review:begin nz-pk-20261224-ritonavir-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ritonavir. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The absolute bioavailability of ritonavir has not been determined. After a 600 mg dose of oral solution, peak concentrations of ritonavir were achieved approximately 2 hours and 4 hours after dosing under fasting and non-fasting (514 KCal; 9% fat, 12% protein, and 79% carbohydrate) conditions, respectively." |
| Metabolism | "Nearly all of the plasma radioactivity after a single oral 600 mg dose of 14 C-ritonavir oral solution (n = 5) was attributed to unchanged ritonavir. Five ritonavir metabolites have been identified in human urine and feces." |
| Elimination | "In a study of five subjects receiving a 600 mg dose of 14 C-ritonavir oral solution, 11.3 ± 2.8% of the dose was excreted into the urine, with 3.5 ± 1.8% of the dose excreted as unchanged parent drug. In that study, 86.4 ± 2.9% of the dose was excreted in the feces with 33.8 ± 10.8% of the dose excreted as unchanged parent drug." |

Source: [DailyMed: ritonavir prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19503bc4-3443-4ad4-aa27-437f4f3288b1), label version 2024-04-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ritonavir-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions are recorded. Examples include:
  - **Major**: loperamide, triamcinolone, budesonide
  - **Moderate**: acarbose, hydrocortisone, albiglutide, alogliptin, metformin, alosetron, bupropion, aprepitant, dexamethasone, lorcaserin, betamethasone, metronidazole, canagliflozin, chlorpropamide, clarithromycin
- **Knowledge-graph contraindication signals** (from drug-disease relationships, not label text): conditions flagged include
  - long QT syndrome, torsades de pointes, heart conduction disease, atrioventricular block, sudden cardiac arrest
  - cardiomyopathy, myocardial ischemia, coronary artery disease
  - pancreatitis, liver disease, cirrhosis, gallbladder disease
  - diabetes, hyperglycemia, diabetic ketoacidosis
  - hypertriglyceridemia, hyperbilirubinemia, gout, hemophilia, chronic hepatitis B infection

Please refer to the package insert for formal warnings and contraindications, as label-based safety text was not available.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for feline acquired immunodeficiency syndrome has a high model score and a plausible lentiviral protease rationale, but there is no trial or literature support (evidence level L5). Feline immunodeficiency is also a veterinary condition, so it falls outside human drug repurposing and would need veterinary regulatory review.

<!-- review:begin nz-lic-20261031-ritonavir-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction for feline acquired immunodeficiency syndrome has a high model score and a plausible lentiviral protease rationale, but there is no trial or literature support (evidence level L5). Ritonavir's only New Zealand licence is cancelled, and its interaction burden is heavy." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-ritonavir-1 -->

**To proceed, the following is needed:**
- Mechanism-of-action data for ritonavir (for example from DrugBank)
- Package insert warnings and contraindications from Medsafe
- Direct evidence of ritonavir activity against FIV (in vitro and veterinary studies)
- A decision on whether the target is human or veterinary use, since SIV is mainly a research model of HIV
- A review of the neurodevelopmental disorder prediction before any further work, given the absence of a mechanistic link

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Ritonavir's only New Zealand licence is cancelled, and its interaction burden is heavy" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism-of-action data are not available in the data compiled for this report, so this description relies on general pharmacological knowledge" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: Norvir (ritonavir) prescribing information, AbbVie Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2849298e-de6e-47bb-8194-56e075b33fc3) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: ritonavir prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19503bc4-3443-4ad4-aa27-437f4f3288b1) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Norvir added as a quotation | Added a sourced section | [Norvir — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/norvirtaboralsolnNewPresentation.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

